package check

import (
	"encoding/binary"
	"hash/fnv"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

// Names of the checks in this file. The first four are properties of Figure 3.
const (
	LogMatching           = "log-matching"
	LeaderCompleteness    = "leader-completeness"
	CommittedNeverChanges = "committed-never-changes"
	StateMachineSafety    = "state-machine-safety"
	SameState             = "same-state"
)

// position names an entry the way Raft does: by index and term.
type position struct{ index, term uint64 }

// nodeLog is our copy of one node's log, reduced to a fingerprint per entry.
// prints[i] belongs to index base+i+1.
type nodeLog struct {
	base   uint64
	prints []fingerprint
}

// fingerprint covers an entry and everything before it. If two logs have the
// same fingerprint at some index, they are equal up to there.
type fingerprint uint64

func (p fingerprint) extend(e raft.Entry) fingerprint {
	h := fnv.New64a()
	var b [24]byte
	binary.LittleEndian.PutUint64(b[0:], uint64(p))
	binary.LittleEndian.PutUint64(b[8:], e.Index)
	binary.LittleEndian.PutUint64(b[16:], e.Term)
	h.Write(b[:])
	h.Write(e.Data)
	return fingerprint(h.Sum64())
}

func (l *nodeLog) last() uint64 { return l.base + uint64(len(l.prints)) }

// at returns the fingerprint at index, or false if the log has no such entry
// or only a snapshot of it.
func (l *nodeLog) at(index uint64) (fingerprint, bool) {
	if index <= l.base || index > l.last() {
		return 0, false
	}
	return l.prints[index-l.base-1], true
}

type application struct {
	entry fingerprint // of the entry alone, without history
	state uint64
}

// Replication checks the log properties of Figure 3.
type Replication struct {
	logs    map[raft.NodeID]*nodeLog
	known   map[position]fingerprint // every entry ever saved by anyone
	commits map[raft.NodeID]uint64   // last commit index seen per node
	leaders map[uint64]bool          // terms whose leader was checked

	// committed[i] is the fingerprint at index i+1, and commitTerm[i] a term in
	// which it was committed for certain.
	committed  []fingerprint
	commitTerm []uint64

	applied map[uint64]application
}

func NewReplication() *Replication {
	return &Replication{
		logs:    map[raft.NodeID]*nodeLog{},
		known:   map[position]fingerprint{},
		commits: map[raft.NodeID]uint64{},
		leaders: map[uint64]bool{},
		applied: map[uint64]application{},
	}
}

func (c *Replication) log(id raft.NodeID) *nodeLog {
	if c.logs[id] == nil {
		c.logs[id] = &nodeLog{}
	}
	return c.logs[id]
}

// OnPersisted checks log entries that a node saved, in order.
func (c *Replication) OnPersisted(id raft.NodeID, entries []raft.Entry) error {
	for _, e := range entries {
		if err := c.save(id, e); err != nil {
			return err
		}
	}
	return nil
}

func (c *Replication) save(id raft.NodeID, e raft.Entry) error {
	log := c.log(id)
	if e.Index <= log.base || e.Index > log.last()+1 {
		return violation(LogMatching, "n%d saved entry %d in a log of %d to %d", id, e.Index, log.base+1, log.last())
	}
	log.prints = log.prints[:e.Index-log.base-1]
	var before fingerprint
	if len(log.prints) > 0 {
		before = log.prints[len(log.prints)-1]
	}
	print := before.extend(e)
	log.prints = append(log.prints, print)

	pos := position{e.Index, e.Term}
	if other, ok := c.known[pos]; ok && other != print {
		return violation(LogMatching, "n%d has entry %d of term %d, but it or its history differs from another node's",
			id, e.Index, e.Term)
	}
	c.known[pos] = print
	return nil
}

// OnLogReplaced reloads our copy of a node's log after the node installed a
// snapshot, which can drop, keep or extend its log in one step.
func (c *Replication) OnLogReplaced(id raft.NodeID, st raft.State) error {
	for _, pos := range []position{{st.Snapshot.Index, st.Snapshot.Term}, {st.LogBase, st.LogBaseTerm}} {
		if _, ok := c.known[pos]; !ok && pos.index > 0 {
			return violation(LogMatching, "n%d has a snapshot of entry %d, term %d, which nobody saved", id, pos.index, pos.term)
		}
	}
	log := &nodeLog{}
	if st.LogBase > 0 {
		log.base = st.LogBase - 1
		log.prints = []fingerprint{c.known[position{st.LogBase, st.LogBaseTerm}]}
	}
	c.logs[id] = log
	return c.OnPersisted(id, st.Entries)
}

// OnRestart reloads our copy of a node's log from what it found on disk. That
// may include entries whose sync had not finished before the crash. The commit
// index is not stored, so it may start lower than before.
func (c *Replication) OnRestart(id raft.NodeID, st raft.State) error {
	delete(c.commits, id)
	return c.OnLogReplaced(id, st)
}

// OnStatus checks a node's state. Call it only when all of it is on disk.
func (c *Replication) OnStatus(st raft.Status) error {
	if err := c.checkCommit(st); err != nil {
		return err
	}
	if st.Role == raft.Leader && !c.leaders[st.Term] {
		c.leaders[st.Term] = true
		return c.checkNewLeader(st)
	}
	return nil
}

func (c *Replication) checkCommit(st raft.Status) error {
	prev := c.commits[st.ID]
	if st.Commit < prev {
		return violation(CommittedNeverChanges, "n%d moved its commit index from %d back to %d", st.ID, prev, st.Commit)
	}
	c.commits[st.ID] = st.Commit
	if err := c.noteCommitted(st.ID, st.Term, st.Commit); err != nil || st.Commit == 0 {
		return err
	}
	log := c.log(st.ID)
	// A fingerprint covers the whole history, so one comparison is enough.
	if print, ok := log.at(st.Commit); ok && print != c.committed[st.Commit-1] {
		return violation(CommittedNeverChanges, "n%d has committed up to %d, but its log differs from what was committed before",
			st.ID, st.Commit)
	}
	return nil
}

// noteCommitted records entries up to index as committed, if that is news.
func (c *Replication) noteCommitted(id raft.NodeID, term, index uint64) error {
	for next := uint64(len(c.committed)) + 1; next <= index; next++ {
		print, ok := c.log(id).at(next)
		if !ok {
			return violation(CommittedNeverChanges, "n%d claims entry %d is committed, but does not have it", id, next)
		}
		c.committed = append(c.committed, print)
		c.commitTerm = append(c.commitTerm, term)
	}
	return nil
}

// checkNewLeader checks Leader Completeness: a leader has every entry that was
// committed in an earlier term. Entries committed in a later term do not
// count, because votes can arrive so late that a candidate wins an old term.
func (c *Replication) checkNewLeader(st raft.Status) error {
	index := len(c.committed)
	for index > 0 && c.commitTerm[index-1] >= st.Term {
		index--
	}
	if index == 0 {
		return nil
	}
	log := c.log(st.ID)
	if uint64(index) <= log.base {
		return nil // covered by a snapshot, which holds only committed entries
	}
	if print, ok := log.at(uint64(index)); !ok || print != c.committed[index-1] {
		return violation(LeaderCompleteness, "n%d leads term %d without entry %d, committed in term %d or earlier",
			st.ID, st.Term, index, c.commitTerm[index-1])
	}
	return nil
}

// OnApplied checks an entry that a node applied, given the fingerprint of its
// store afterwards. It also notes the commit: the node may put the entry in a
// snapshot next and crash before anyone looks at its status.
func (c *Replication) OnApplied(st raft.Status, e raft.Entry, stateHash uint64) error {
	id := st.ID
	if e.Index > st.Commit {
		return violation(StateMachineSafety, "n%d applied entry %d, but only %d are committed", id, e.Index, st.Commit)
	}
	if err := c.noteCommitted(id, st.Term, e.Index); err != nil {
		return err
	}
	now := application{entry: fingerprint(0).extend(e), state: stateHash}
	first, ok := c.applied[e.Index]
	switch {
	case !ok:
		c.applied[e.Index] = now
	case first.entry != now.entry:
		return violation(StateMachineSafety, "n%d applied a different entry %d than another node", id, e.Index)
	case first.state != now.state:
		return violation(SameState, "n%d applied the same entry %d as another node but its store differs", id, e.Index)
	}
	return nil
}
