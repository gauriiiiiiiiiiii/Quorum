package driver

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/bugs"
	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

// memDisk keeps files in memory. The test decides when a sync finishes.
type memDisk struct {
	files map[string][]byte
	syncs int
}

func (d *memDisk) Read(file string) []byte          { return d.files[file] }
func (d *memDisk) Append(file string, data []byte)  { d.files[file] = append(d.files[file], data...) }
func (d *memDisk) Replace(file string, data []byte) { d.files[file] = data }
func (d *memDisk) Sync()                            { d.syncs++ }

type fixedRand struct{}

func (fixedRand) IntN(int) int { return 0 }

type harness struct {
	*Driver
	t       *testing.T
	disk    *memDisk
	sent    []raft.Message
	replies []Reply
}

func newHarness(t *testing.T, size int, disk *memDisk, change func(*Config)) *harness {
	t.Helper()
	h := &harness{t: t, disk: disk}
	cfg := Config{
		Raft:  raft.Config{ID: 1, ElectionTicks: 10, HeartbeatTicks: 3, Rand: fixedRand{}},
		Disk:  disk,
		Send:  func(m raft.Message) { h.sent = append(h.sent, m) },
		Reply: func(r Reply) { h.replies = append(h.replies, r) },
	}
	for id := raft.NodeID(1); id <= raft.NodeID(size); id++ {
		cfg.Raft.Peers = append(cfg.Raft.Peers, id)
	}
	if change != nil {
		change(&cfg)
	}
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	h.Driver = d
	h.settle()
	return h
}

func newDisk() *memDisk { return &memDisk{files: map[string][]byte{}} }

// settle finishes every outstanding sync.
func (h *harness) settle() {
	for h.Syncing() {
		h.SyncDone()
	}
}

func (h *harness) tick(count int) {
	for range count {
		h.Handle(Input{Tick: true})
		h.settle()
	}
}

func (h *harness) request(id uint64, cmd kv.Command) {
	h.Handle(Input{Request: &Request{ID: id, Command: cmd}})
}

func (h *harness) requireReplies(want ...Reply) {
	h.t.Helper()
	if !reflect.DeepEqual(h.replies, want) {
		h.t.Fatalf("replies:\n got  %+v\n want %+v", h.replies, want)
	}
}

func put(seq uint64, key, value string) kv.Command {
	return kv.Command{Client: 1, Seq: seq, Op: kv.Put, Key: key, Value: value}
}

func TestMessagesWaitForSync(t *testing.T) {
	h := newHarness(t, 3, newDisk(), nil)
	h.Handle(Input{Message: &raft.Message{Type: raft.RequestVote, From: 2, To: 1, Term: 1}})
	if len(h.sent) != 0 || !h.Syncing() {
		t.Fatalf("sent %+v before the vote was durable", h.sent)
	}
	h.SyncDone()
	if len(h.sent) != 1 || !h.sent[0].Granted {
		t.Fatalf("sent %+v after the sync, want one granted vote", h.sent)
	}
}

func TestPlantedBugVoteBeforePersist(t *testing.T) {
	h := newHarness(t, 3, newDisk(), func(c *Config) { c.Raft.Bugs = bugs.Flags{VoteBeforePersist: true} })
	h.Handle(Input{Message: &raft.Message{Type: raft.RequestVote, From: 2, To: 1, Term: 1}})
	if len(h.sent) != 1 || !h.Syncing() {
		t.Fatalf("sent %d messages, syncing %v; the bug should send first", len(h.sent), h.Syncing())
	}
	if h.SyncDone(); len(h.sent) != 1 {
		t.Error("the message was sent twice")
	}
}

// Inputs that arrive during a sync are handled together afterwards, so many
// requests share the next sync.
func TestInputsDuringSyncAreBatched(t *testing.T) {
	h := newHarness(t, 1, newDisk(), nil)
	h.tick(10)
	before := h.disk.syncs
	for i := uint64(1); i <= 20; i++ {
		h.request(i, kv.Command{Client: i, Seq: 1, Op: kv.Put, Key: "k", Value: fmt.Sprint(i)})
	}
	h.settle()
	if len(h.replies) != 20 {
		t.Fatalf("%d replies, want 20", len(h.replies))
	}
	if got := h.disk.syncs - before; got != 2 {
		t.Errorf("%d syncs for 20 requests, want 2: one for the first, one for the rest", got)
	}
}

func TestReadYourWrite(t *testing.T) {
	h := newHarness(t, 1, newDisk(), nil)
	h.tick(10)
	h.request(1, put(1, "k", "v"))
	if h.requireReplies(); !h.Syncing() {
		t.Fatal("no sync for the new entry")
	}
	h.settle()
	h.request(2, kv.Command{Op: kv.Get, Key: "k"})
	h.requireReplies(
		Reply{ID: 1, Status: OK, Leader: 1, Result: kv.Result{OK: true}},
		Reply{ID: 2, Status: OK, Leader: 1, Result: kv.Result{OK: true, Found: true, Value: "v"}},
	)
}

func TestFollowerPointsToLeader(t *testing.T) {
	h := newHarness(t, 3, newDisk(), nil)
	h.Handle(Input{Message: &raft.Message{Type: raft.AppendEntries, From: 3, To: 1, Term: 1}})
	h.settle()
	h.request(1, put(1, "k", "v"))
	h.request(2, kv.Command{Op: kv.Get, Key: "k"})
	h.requireReplies(Reply{ID: 1, Status: NotLeader, Leader: 3}, Reply{ID: 2, Status: NotLeader, Leader: 3})
}

func TestLostLeadershipIsReported(t *testing.T) {
	h := newHarness(t, 3, newDisk(), nil)
	h.tick(10)
	vote := raft.Message{Type: raft.RequestVoteReply, From: 2, To: 1, Term: 1, Granted: true}
	h.Handle(Input{Message: &vote})
	h.settle()
	h.request(7, put(1, "k", "v"))
	h.request(8, kv.Command{Op: kv.Get, Key: "k"})
	h.settle()
	h.requireReplies()
	h.Handle(Input{Message: &raft.Message{Type: raft.AppendEntries, From: 3, To: 1, Term: 2}})
	h.settle()
	// The write may still be committed by a later leader. The read had no effect.
	h.requireReplies(Reply{ID: 7, Status: Unknown, Leader: 3}, Reply{ID: 8, Status: NotLeader, Leader: 3})
}

func TestRestartRecoversData(t *testing.T) {
	for _, snapshotEvery := range []int{0, 4} {
		t.Run(fmt.Sprintf("snapshot every %d", snapshotEvery), func(t *testing.T) {
			change := func(c *Config) { c.SnapshotEvery = snapshotEvery; c.KeepEntries = 2 }
			disk := newDisk()
			h := newHarness(t, 1, disk, change)
			h.tick(10)
			for i := uint64(1); i <= 10; i++ {
				h.request(i, put(i, fmt.Sprintf("k%d", i), "v"))
				h.settle()
			}
			if hasSnapshot := disk.files["snapshot"] != nil; hasSnapshot != (snapshotEvery > 0) {
				t.Fatalf("snapshot file present: %v", hasSnapshot)
			}
			hash := h.StateHash()

			h = newHarness(t, 1, disk, change)
			h.tick(10)
			if h.StateHash() != hash {
				t.Error("the state after the restart differs")
			}
		})
	}
}

func TestSnapshotFromLeaderIsInstalled(t *testing.T) {
	store := kv.NewStore()
	store.Apply(put(1, "k", "from snapshot"))
	disk := newDisk()
	h := newHarness(t, 3, disk, nil)
	h.Handle(Input{Message: &raft.Message{
		Type: raft.InstallSnapshot, From: 2, To: 1, Term: 1, Done: true,
		Snapshot: &raft.Snapshot{Index: 5, Term: 1, Data: store.Snapshot()},
	}})
	if len(h.sent) != 0 {
		t.Fatal("acknowledged a snapshot that was not durable")
	}
	h.settle()
	if h.StateHash() != store.Hash() || len(h.sent) != 1 || h.sent[0].MatchIndex != 5 {
		t.Errorf("snapshot not installed or not acknowledged: %+v", h.sent)
	}
	if h = newHarness(t, 3, disk, nil); h.StateHash() != store.Hash() {
		t.Error("the snapshot did not survive a restart")
	}
}

// During a slow sync a snapshot and the entries after it can pile up and be
// saved as one batch. The simulator found this case.
func TestSnapshotAndEntriesInOneBatch(t *testing.T) {
	store := kv.NewStore()
	disk := newDisk()
	h := newHarness(t, 3, disk, nil)
	h.Handle(
		Input{Message: &raft.Message{Type: raft.InstallSnapshot, From: 2, To: 1, Term: 1, Done: true,
			Snapshot: &raft.Snapshot{Index: 5, Term: 1, Data: store.Snapshot()}}},
		Input{Message: &raft.Message{Type: raft.AppendEntries, From: 2, To: 1, Term: 1,
			PrevLogIndex: 5, PrevLogTerm: 1, LeaderCommit: 6,
			Entries: []raft.Entry{{Index: 6, Term: 1, Data: put(1, "k", "v").Encode()}}}},
	)
	h.settle()
	store.Apply(put(1, "k", "v"))
	if h.Applied() != 6 || h.StateHash() != store.Hash() {
		t.Errorf("applied up to %d, want 6 with k=v", h.Applied())
	}
	if h = newHarness(t, 3, disk, nil); h.Status().LastIndex != 6 {
		t.Errorf("log ends at %d after a restart, want 6", h.Status().LastIndex)
	}
}

func TestDelayedApplyCatchesUp(t *testing.T) {
	delay := true
	h := newHarness(t, 1, newDisk(), func(c *Config) {
		c.Raft.Buggify = func(site string) bool { return site == "delay-apply" && delay }
	})
	h.tick(10)
	h.request(1, put(1, "k", "v"))
	h.request(2, kv.Command{Op: kv.Get, Key: "k"})
	h.settle()
	h.requireReplies()
	delay = false
	h.tick(1)
	if len(h.replies) != 2 || h.replies[1].Result.Value != "v" {
		t.Errorf("replies after catching up: %+v", h.replies)
	}
}

// Losing the leadership and winning it back within one batch must not leave
// the old requests waiting for ever.
func TestLeadershipLostAndRegainedInOneBatch(t *testing.T) {
	h := newHarness(t, 3, newDisk(), nil)
	h.tick(10)
	grant := func(term uint64) Input {
		return Input{Message: &raft.Message{Type: raft.RequestVoteReply, From: 2, To: 1, Term: term, Granted: true}}
	}
	h.Handle(grant(1))
	h.settle()
	h.request(1, kv.Command{Op: kv.Get, Key: "k"})
	batch := []Input{{Message: &raft.Message{Type: raft.AppendEntriesReply, From: 3, To: 1, Term: 2}}}
	for range 10 {
		batch = append(batch, Input{Tick: true})
	}
	h.Handle(append(batch, grant(3))...)
	h.settle()
	if st := h.Status(); st.Role != raft.Leader || st.Term != 3 {
		t.Fatalf("setup: %+v, want the leader of term 3", st)
	}
	h.requireReplies(Reply{ID: 1, Status: NotLeader, Leader: 1})
}
