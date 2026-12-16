// Package driver connects a Raft node to a disk, a network and the key-value
// store. The simulator and the real server run this same code; only the disk
// and the network behind it differ.
//
// A Driver never blocks. When it starts a disk sync it stops and waits for
// SyncDone. Inputs that arrive meanwhile are queued and handled as one batch,
// so they share the next sync (group commit).
package driver

import (
	"fmt"
	"maps"
	"slices"

	"github.com/gauriiiiiiiiiiii/quorum/internal/env"
	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
	"github.com/gauriiiiiiiiiiii/quorum/internal/wal"
)

// Input is one thing that happened. Exactly one field is set.
type Input struct {
	Tick    bool
	Message *raft.Message
	Request *Request
}

// Request is a client command. The caller picks an ID that is unique among
// requests in progress on this node.
type Request struct {
	ID      uint64
	Command kv.Command
}

type Status uint8

const (
	OK        Status = iota + 1
	NotLeader        // nothing happened; try the node in Reply.Leader
	Unknown          // a write may or may not take effect; retry with the same Seq
)

func (s Status) String() string {
	switch s {
	case OK:
		return "ok"
	case NotLeader:
		return "not leader"
	case Unknown:
		return "outcome unknown"
	}
	return fmt.Sprintf("Status(%d)", uint8(s))
}

type Reply struct {
	ID     uint64
	Status Status
	Leader raft.NodeID // best guess, or None
	Result kv.Result   // only if Status is OK
}

// Observer sees every durable and applied change. The simulator's checkers use
// it; the real server has none.
type Observer interface {
	// Persisted is called once rd is durable and before anything is sent.
	Persisted(rd raft.Ready)
	// Applied is called after an entry changed the store.
	Applied(e raft.Entry, stateHash uint64)
}

type Config struct {
	Raft raft.Config
	Disk env.Disk

	Send  func(raft.Message) // must not block or call back
	Reply func(Reply)        // same

	// SnapshotEvery is the number of applied entries between snapshots, 0 for
	// never. KeepEntries of them stay in the log for slow followers.
	SnapshotEvery int
	KeepEntries   int

	Observer Observer // may be nil
}

type pendingWrite struct {
	index, term uint64
	id          uint64
}

type pendingRead struct {
	key  string
	term uint64
}

type confirmedRead struct {
	id, index uint64
}

// Driver owns one Raft node and its store. It is not safe for concurrent use.
type Driver struct {
	cfg   Config
	node  *raft.Node
	store *kv.Store

	syncing bool
	held    raft.Ready // waits for the sync to finish
	queue   []Input    // arrived during the sync

	toApply   []raft.Entry
	applied   uint64
	snapshot  uint64 // index of the latest snapshot
	writes    []pendingWrite
	reads     map[uint64]pendingRead // by request ID
	confirmed []confirmedRead        // safe once applied reaches index
}

// New loads a node's state from disk. The driver starts out syncing: it rewrites
// the log file before doing anything else. That removes a torn record at the
// end, and makes sure that what was read is really on disk and not just in the
// operating system's cache.
func New(cfg Config) (*Driver, error) {
	st, err := wal.Load(cfg.Disk)
	if err != nil {
		return nil, err
	}
	d := &Driver{
		cfg:      cfg,
		store:    kv.NewStore(),
		applied:  st.Snapshot.Index,
		snapshot: st.Snapshot.Index,
		reads:    map[uint64]pendingRead{},
	}
	d.store.ForgetSessions = cfg.Raft.Bugs.ForgetSessions
	if st.Snapshot.Index > 0 {
		if err := d.store.Restore(st.Snapshot.Data); err != nil {
			return nil, fmt.Errorf("driver: snapshot: %w", err)
		}
	}
	d.node = raft.New(cfg.Raft, st)
	cfg.Disk.Replace(wal.LogFile, wal.EncodeLog(st))
	d.startSync()
	return d, nil
}

// Syncing reports whether the driver waits for SyncDone.
func (d *Driver) Syncing() bool       { return d.syncing }
func (d *Driver) Status() raft.Status { return d.node.Status() }
func (d *Driver) State() raft.State   { return d.node.State() }
func (d *Driver) Applied() uint64     { return d.applied }
func (d *Driver) StateHash() uint64   { return d.store.Hash() }

// Handle processes inputs as one batch that shares a disk sync: first ticks and
// messages in order, then requests.
func (d *Driver) Handle(inputs ...Input) {
	if d.syncing {
		for _, in := range inputs {
			// A blocked server misses ticks; it does not make up for them.
			if !in.Tick {
				d.queue = append(d.queue, in)
			}
		}
		return
	}
	var rd raft.Ready
	var writes, reads []Request
	for _, in := range inputs {
		switch {
		case in.Tick:
			rd.Merge(d.node.Tick())
		case in.Message != nil:
			rd.Merge(d.node.Step(*in.Message))
		case in.Request.Command.Op == kv.Get:
			reads = append(reads, *in.Request)
		default:
			writes = append(writes, *in.Request)
		}
	}
	// Requests that wait at the same time have no required order among each
	// other. Grouping them saves messages: one per follower for all writes, and
	// one round of heartbeats for all reads.
	if len(writes) > 0 {
		rd.Merge(d.propose(writes))
	}
	if len(reads) > 0 {
		rd.Merge(d.startReads(reads))
	}
	d.persist(rd)
}

// SyncDone tells the driver that the sync it started has finished.
func (d *Driver) SyncDone() {
	d.syncing = false
	d.finish()
	if !d.syncing && len(d.queue) > 0 {
		queue := d.queue
		d.queue = nil
		d.Handle(queue...)
	}
}

func (d *Driver) propose(requests []Request) raft.Ready {
	commands := make([][]byte, len(requests))
	for i, req := range requests {
		commands[i] = req.Command.Encode()
	}
	first, rd := d.node.Propose(commands...)
	for i, req := range requests {
		if first == 0 {
			d.reply(req.ID, NotLeader, kv.Result{})
			continue
		}
		d.writes = append(d.writes, pendingWrite{index: first + uint64(i), term: d.node.Status().Term, id: req.ID})
	}
	return rd
}

func (d *Driver) startReads(requests []Request) raft.Ready {
	ids := make([]uint64, len(requests))
	for i, req := range requests {
		ids[i] = req.ID
	}
	ok, rd := d.node.ReadIndex(ids...)
	for _, req := range requests {
		if ok {
			d.reads[req.ID] = pendingRead{key: req.Command.Key, term: d.node.Status().Term}
		} else {
			d.reply(req.ID, NotLeader, kv.Result{})
		}
	}
	return rd
}

func (d *Driver) reply(id uint64, status Status, result kv.Result) {
	d.cfg.Reply(Reply{ID: id, Status: status, Leader: d.node.Status().Leader, Result: result})
}

// persist writes rd to disk. Nothing in rd may have any visible effect until
// the sync is done: a vote or an acknowledgement is a promise that has to
// survive a crash.
func (d *Driver) persist(rd raft.Ready) {
	d.held = rd
	if d.cfg.Raft.Bugs.VoteBeforePersist && rd.HardState != nil {
		d.send(d.held.Messages)
		d.held.Messages = nil
	}
	switch {
	case rd.Snapshot != nil:
		// Snapshot first. If a crash comes between the two, wal.Load sees that
		// the log is older than the snapshot and drops it.
		d.cfg.Disk.Replace(wal.SnapshotFile, wal.EncodeSnapshot(*rd.Snapshot))
		d.cfg.Disk.Replace(wal.LogFile, wal.EncodeLog(d.node.State()))
	case rd.HardState != nil || len(rd.Entries) > 0:
		d.cfg.Disk.Append(wal.LogFile, encodeChanges(rd))
	default:
		d.finish()
		return
	}
	d.startSync()
}

func encodeChanges(rd raft.Ready) []byte {
	var b []byte
	if rd.HardState != nil {
		b = wal.AppendHardState(b, *rd.HardState)
	}
	for _, e := range rd.Entries {
		b = wal.AppendEntry(b, e)
	}
	return b
}

func (d *Driver) startSync() {
	d.syncing = true
	d.cfg.Disk.Sync()
}

func (d *Driver) send(messages []raft.Message) {
	for _, m := range messages {
		d.cfg.Send(m)
	}
}

// finish carries out the held Ready, which is durable by now.
func (d *Driver) finish() {
	rd := d.held
	d.held = raft.Ready{}
	if d.cfg.Observer != nil {
		d.cfg.Observer.Persisted(rd)
	}
	d.send(rd.Messages)
	if rd.Snapshot != nil {
		d.install(*rd.Snapshot)
	}
	d.toApply = append(d.toApply, rd.Committed...)
	for _, r := range rd.ReadStates {
		d.confirmed = append(d.confirmed, confirmedRead{id: r.ID, index: r.Index})
	}
	if !d.cfg.Raft.Buggify.At("delay-apply") {
		d.apply()
		d.serveReads()
	}
	d.failAbandoned()
	d.maybeSnapshot()
}

func (d *Driver) install(s raft.Snapshot) {
	if err := d.store.Restore(s.Data); err != nil {
		panic(fmt.Sprintf("driver: malformed snapshot from the leader: %v", err))
	}
	d.applied, d.snapshot = s.Index, s.Index
}

func (d *Driver) apply() {
	for _, e := range d.toApply {
		if e.Index <= d.applied {
			continue // already part of an installed snapshot
		}
		var result kv.Result
		if len(e.Data) > 0 {
			cmd, err := kv.DecodeCommand(e.Data)
			if err != nil {
				panic(fmt.Sprintf("driver: malformed committed entry %d: %v", e.Index, err))
			}
			result = d.store.Apply(cmd)
		}
		d.applied = e.Index
		d.answerWrite(e, result)
		if d.cfg.Observer != nil {
			d.cfg.Observer.Applied(e, d.store.Hash())
		}
	}
	d.toApply = nil
}

// answerWrite replies to the request that proposed e, if it was made here.
func (d *Driver) answerWrite(e raft.Entry, result kv.Result) {
	for len(d.writes) > 0 && d.writes[0].index <= e.Index {
		w := d.writes[0]
		d.writes = d.writes[1:]
		if w.index == e.Index && w.term == e.Term {
			d.reply(w.id, OK, result)
		} else {
			d.reply(w.id, Unknown, kv.Result{}) // another leader's entry took the slot
		}
	}
}

func (d *Driver) serveReads() {
	waiting := d.confirmed[:0]
	for _, r := range d.confirmed {
		if r.index > d.applied {
			waiting = append(waiting, r)
			continue
		}
		if read, ok := d.reads[r.id]; ok {
			delete(d.reads, r.id)
			d.reply(r.id, OK, d.store.Get(read.key))
		}
	}
	d.confirmed = waiting
}

// failAbandoned answers requests that this node can no longer complete because
// it lost the leadership it accepted them under. It may already lead again, in
// a later term.
func (d *Driver) failAbandoned() {
	st := d.node.Status()
	abandoned := func(term uint64) bool { return st.Role != raft.Leader || term != st.Term }

	kept := d.writes[:0]
	for _, w := range d.writes {
		if abandoned(w.term) {
			d.reply(w.id, Unknown, kv.Result{})
		} else {
			kept = append(kept, w)
		}
	}
	d.writes = kept

	if len(d.reads) == 0 {
		return
	}
	for _, id := range slices.Sorted(maps.Keys(d.reads)) {
		if abandoned(d.reads[id].term) {
			d.reply(id, NotLeader, kv.Result{})
			delete(d.reads, id)
		}
	}
}

// maybeSnapshot saves the store and shortens the log once enough entries have
// been applied since the last snapshot.
func (d *Driver) maybeSnapshot() {
	every := uint64(d.cfg.SnapshotEvery)
	if every == 0 {
		return
	}
	if d.cfg.Raft.Buggify.At("early-snapshot") {
		every = 1
	}
	if d.applied < d.snapshot+every {
		return
	}
	d.node.Compact(d.applied, d.store.Snapshot(), uint64(d.cfg.KeepEntries))
	st := d.node.State()
	d.cfg.Disk.Replace(wal.SnapshotFile, wal.EncodeSnapshot(st.Snapshot))
	d.cfg.Disk.Replace(wal.LogFile, wal.EncodeLog(st))
	d.snapshot = d.applied
	d.startSync()
}
