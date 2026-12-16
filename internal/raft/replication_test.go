package raft

import (
	"reflect"
	"testing"
)

// logOf builds a log whose entry i+1 has term terms[i].
func logOf(terms ...uint64) []Entry {
	var entries []Entry
	for i, term := range terms {
		entries = append(entries, Entry{Index: uint64(i + 1), Term: term, Data: []byte{byte(term)}})
	}
	return entries
}

func termsOf(n *Node) []uint64 {
	var terms []uint64
	for _, e := range n.State().Entries {
		terms = append(terms, e.Term)
	}
	return terms
}

// elect makes node 1 of a 3-node cluster the leader of the next term.
func elect(t *testing.T, st State) *Node {
	t.Helper()
	n := New(testConfig(3), st)
	tick(n, testElectionTicks)
	n.Step(Message{Type: RequestVoteReply, From: 2, To: 1, Term: st.HardState.Term + 1, Granted: true})
	requireRole(t, n, Leader, st.HardState.Term+1)
	return n
}

func ack(from NodeID, term, match uint64) Message {
	return Message{Type: AppendEntriesReply, From: from, To: 1, Term: term, Success: true, MatchIndex: match}
}

func TestProposeOnlyOnLeader(t *testing.T) {
	n := newTestNode(3, HardState{})
	if index, rd := n.Propose([]byte("x")); index != 0 || rd.Entries != nil {
		t.Errorf("a follower accepted a proposal: index %d, %+v", index, rd)
	}
	n = newLeader(t)
	index, rd := n.Propose([]byte("x"))
	want := []Entry{{Index: 2, Term: 1, Data: []byte("x")}}
	if index != 2 || !reflect.DeepEqual(rd.Entries, want) {
		t.Errorf("index %d, entries %+v, want 2 and %+v", index, rd.Entries, want)
	}
}

func TestProposalsShareOneMessage(t *testing.T) {
	n := newLeader(t)
	n.Step(ack(2, 1, 1))
	n.Step(ack(3, 1, 1))
	first, rd := n.Propose([]byte("a"), []byte("b"), []byte("c"))
	if first != 2 || len(rd.Entries) != 3 || len(rd.Messages) != 2 || len(rd.Messages[0].Entries) != 3 {
		t.Errorf("first index %d, %d entries, messages %+v; want 2, 3 and one message per follower",
			first, len(rd.Entries), rd.Messages)
	}
	if ok, rd := n.ReadIndex(1, 2, 3); !ok || len(rd.Messages) != 2 {
		t.Errorf("three reads sent %d messages, want one per follower", len(rd.Messages))
	}
}

func TestCommitNeedsMajority(t *testing.T) {
	n := newLeader(t)
	n.Propose([]byte("x"))
	if got := n.Status().Commit; got != 0 {
		t.Fatalf("commit %d before any ack", got)
	}
	rd := n.Step(ack(2, 1, 2))
	if n.Status().Commit != 2 || len(rd.Committed) != 2 {
		t.Fatalf("commit %d, handed out %+v, want entries 1 and 2", n.Status().Commit, rd.Committed)
	}
	if rd = n.Step(ack(3, 1, 2)); len(rd.Committed) != 0 {
		t.Errorf("entries handed out twice: %+v", rd.Committed)
	}
}

// Figure 8: entry 2 (term 2) is on a majority, but committing it by counting
// would be wrong, because a node with an entry of term 3 could still win.
func TestFigure8OldTermIsNotCommittedByCounting(t *testing.T) {
	st := State{HardState: HardState{Term: 3}, Entries: logOf(1, 2)}

	n := elect(t, st) // term 4; its no-op is entry 3
	n.Step(ack(2, 4, 2))
	if got := n.Status().Commit; got != 0 {
		t.Errorf("commit %d after only old-term entries were replicated, want 0", got)
	}
	n.Step(ack(2, 4, 3))
	if got := n.Status().Commit; got != 3 {
		t.Errorf("commit %d once an entry of the leader's own term was replicated, want 3", got)
	}

	cfg := testConfig(3)
	cfg.Bugs.CommitOldTerm = true
	n = New(cfg, st)
	tick(n, testElectionTicks)
	n.Step(Message{Type: RequestVoteReply, From: 2, To: 1, Term: 4, Granted: true})
	n.Step(ack(2, 4, 2))
	if got := n.Status().Commit; got != 2 {
		t.Errorf("with the planted bug commit is %d, want 2", got)
	}
}

// Figure 7: the logs a follower may have when the leader of term 8 takes over.
// The leader must bring every one of them to its own log.
func TestFigure7FollowerLogsAreRepaired(t *testing.T) {
	leaderLog := []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6}
	followers := map[string][]uint64{
		"a: one entry missing":      {1, 1, 1, 4, 4, 5, 5, 6, 6},
		"b: many entries missing":   {1, 1, 1, 4},
		"c: one extra entry":        {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6},
		"d: two extra entries":      {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7},
		"e: missing and extra":      {1, 1, 1, 4, 4, 4, 4},
		"f: missing and more extra": {1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3},
		"empty":                     nil,
	}
	for name, terms := range followers {
		for _, maxEntries := range []int{1, 3, 100} {
			cfg := testConfig(3)
			cfg.MaxEntries = maxEntries
			leader := New(cfg, State{HardState: HardState{Term: 7}, Entries: logOf(leaderLog...)})
			cfg.ID = 2
			follower := New(cfg, State{HardState: HardState{Term: 7}, Entries: logOf(terms...)})

			tick(leader, testElectionTicks)
			rd := leader.Step(Message{Type: RequestVoteReply, From: 3, To: 1, Term: 8, Granted: true})
			trips := exchange(leader, follower, rd.Messages)

			if got, want := termsOf(follower), append(leaderLog, 8); !reflect.DeepEqual(got, want) {
				t.Errorf("%s, max %d: follower log %v, want %v", name, maxEntries, got, want)
			}
			if trips > 25 {
				t.Errorf("%s, max %d: took %d round trips", name, maxEntries, trips)
			}
		}
	}
}

// A refusal names the start of the follower's whole conflicting term, which can
// lie before entries that are known to match. The leader must not take such an
// answer for an old one and ignore it for ever.
func TestRefusalThatPointsBeforeTheMatch(t *testing.T) {
	leader := elect(t, State{HardState: HardState{Term: 3}, Entries: logOf(2, 2, 2, 3)}) // its no-op is entry 5
	leader.Step(ack(2, 4, 2))                                                            // entries 3 to 5 go out, and get lost

	// Node 2 has five entries of term 2. The first two are the leader's as well.
	refuse := Message{Type: AppendEntriesReply, From: 2, To: 1, Term: 4, PrevLogIndex: 5, ConflictIndex: 1}
	rd := leader.Step(refuse)
	if len(rd.Messages) != 1 || rd.Messages[0].PrevLogIndex != 2 || len(rd.Messages[0].Entries) != 3 {
		t.Fatalf("sent %+v, want entries 3 to 5", rd.Messages)
	}

	// This one is old: node 2 matches at entry 2.
	refuse.PrevLogIndex = 2
	if rd := leader.Step(refuse); rd.Messages != nil {
		t.Errorf("an old refusal made the leader send %+v", rd.Messages)
	}
}

// exchange passes messages between the leader (node 1) and node 2 until
// neither has more to say, and returns the number of round trips.
func exchange(leader, follower *Node, toFollower []Message) int {
	trips := 0
	for len(toFollower) > 0 {
		m := toFollower[0]
		toFollower = toFollower[1:]
		if m.To != 2 {
			continue
		}
		trips++
		for _, reply := range follower.Step(m).Messages {
			toFollower = append(toFollower, leader.Step(reply).Messages...)
		}
	}
	return trips
}

func TestAppendEntriesHandling(t *testing.T) {
	tests := []struct {
		name         string
		log          []uint64
		prev, prevT  uint64
		entries      []Entry
		leaderCommit uint64
		wantSuccess  bool
		wantMatch    uint64 // on success
		wantConflict uint64 // on failure
		wantLog      []uint64
		wantCommit   uint64
	}{
		{"appends after a match", []uint64{1}, 1, 1, logOf(1, 2)[1:], 0, true, 2, 0, []uint64{1, 2}, 0},
		{"log too short", []uint64{1}, 3, 1, nil, 3, false, 0, 2, []uint64{1}, 0},
		{"conflict skips the whole bad term", []uint64{1, 2, 2, 2}, 4, 3, nil, 4, false, 0, 2, []uint64{1, 2, 2, 2}, 0},
		{"replaces a conflicting suffix", []uint64{1, 2, 2}, 1, 1, logOf(1, 3)[1:], 0, true, 2, 0, []uint64{1, 3}, 0},
		{"an old message does not cut the log", []uint64{1, 1, 1}, 0, 0, logOf(1), 0, true, 1, 0, []uint64{1, 1, 1}, 0},
		{"commit stops at the last verified entry", []uint64{1, 1, 1}, 1, 1, nil, 3, true, 1, 0, []uint64{1, 1, 1}, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := New(testConfig(3), State{HardState: HardState{Term: 5}, Entries: logOf(tt.log...)})
			rd := n.Step(Message{
				Type: AppendEntries, From: 2, To: 1, Term: 5,
				PrevLogIndex: tt.prev, PrevLogTerm: tt.prevT, Entries: tt.entries, LeaderCommit: tt.leaderCommit,
			})
			requireMessages(t, rd.Messages, []Message{{
				Type: AppendEntriesReply, From: 1, To: 2, Term: 5, PrevLogIndex: tt.prev,
				Success: tt.wantSuccess, MatchIndex: tt.wantMatch, ConflictIndex: tt.wantConflict,
			}})
			if got := termsOf(n); !reflect.DeepEqual(got, tt.wantLog) {
				t.Errorf("log %v, want %v", got, tt.wantLog)
			}
			if got := n.Status().Commit; got != tt.wantCommit {
				t.Errorf("commit %d, want %d", got, tt.wantCommit)
			}
		})
	}
}

// A message in flight holds a slice of the log. Later changes must not reach it.
func TestSentEntriesAreNotOverwritten(t *testing.T) {
	n := elect(t, State{})
	n.Step(ack(2, 1, 1))
	_, rd := n.Propose([]byte("old"))
	sent := rd.Messages[0].Entries

	n.Step(Message{
		Type: AppendEntries, From: 3, To: 1, Term: 2, PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []Entry{{Index: 2, Term: 2, Data: []byte("new")}},
	})
	if len(sent) != 1 || string(sent[0].Data) != "old" {
		t.Errorf("sent entries changed to %+v", sent)
	}
}

func readRound(t *testing.T, rd Ready) uint64 {
	t.Helper()
	if len(rd.Messages) == 0 || rd.Messages[0].Type != AppendEntries {
		t.Fatalf("no heartbeat sent: %+v", rd.Messages)
	}
	return rd.Messages[0].ReadRound
}

func TestReadIndexWaitsForMajority(t *testing.T) {
	n := newLeader(t)
	n.Step(ack(2, 1, 1))
	ok, rd := n.ReadIndex(77)
	if !ok || rd.ReadStates != nil {
		t.Fatalf("ok %v, read states %+v, want accepted but not yet confirmed", ok, rd.ReadStates)
	}
	reply := ack(3, 1, 1)
	reply.ReadRound = readRound(t, rd)
	rd = n.Step(reply)
	if want := []ReadState{{ID: 77, Index: 1}}; !reflect.DeepEqual(rd.ReadStates, want) {
		t.Errorf("read states %+v, want %+v", rd.ReadStates, want)
	}
}

// An ack sent before the read started says nothing about leadership now.
func TestReadIndexIgnoresEarlierAcks(t *testing.T) {
	n := newLeader(t)
	n.Step(ack(2, 1, 1))
	_, rd := n.ReadIndex(1)
	stale := ack(3, 1, 1)
	stale.ReadRound = readRound(t, rd) - 1
	if rd = n.Step(stale); rd.ReadStates != nil {
		t.Errorf("an ack from an earlier round confirmed the read")
	}
}

// Until a leader has committed in its own term it may not know the real commit
// index, so a read must wait.
func TestReadIndexWaitsForFirstCommitOfTerm(t *testing.T) {
	n := newLeader(t)
	if ok, rd := n.ReadIndex(5); !ok || rd.Messages != nil || rd.ReadStates != nil {
		t.Fatalf("the read started before the no-op was committed: %v %+v", ok, rd)
	}
	rd := n.Step(ack(2, 1, 1))
	round := readRound(t, rd)
	reply := ack(2, 1, 1)
	reply.ReadRound = round
	if rd = n.Step(reply); len(rd.ReadStates) != 1 {
		t.Errorf("the read was not confirmed after the commit: %+v", rd)
	}
}

func TestReadIndexOnFollowerAndAfterStepDown(t *testing.T) {
	n := newTestNode(3, HardState{})
	if ok, _ := n.ReadIndex(1); ok {
		t.Error("a follower accepted a read")
	}
	n = newLeader(t)
	n.Step(ack(2, 1, 1))
	_, rd := n.ReadIndex(1)
	round := readRound(t, rd)
	n.Step(Message{Type: AppendEntriesReply, From: 3, To: 1, Term: 9})
	late := ack(2, 1, 1)
	late.ReadRound = round
	if rd = n.Step(late); rd.ReadStates != nil {
		t.Error("a read was confirmed after stepping down")
	}
}

func TestPlantedBugLocalReads(t *testing.T) {
	cfg := testConfig(3)
	cfg.Bugs.LocalReads = true
	n := New(cfg, State{})
	tick(n, testElectionTicks)
	n.Step(Message{Type: RequestVoteReply, From: 2, To: 1, Term: 1, Granted: true})
	if _, rd := n.ReadIndex(1); len(rd.ReadStates) != 1 {
		t.Error("the planted bug should answer without asking anyone")
	}
}

func TestCompactKeepsRecentEntries(t *testing.T) {
	n := newLeader(t)
	for range 9 {
		n.Propose([]byte("x"))
	}
	n.Step(ack(2, 1, 10))
	n.Compact(8, []byte("state"), 3)
	st := n.State()
	if st.Snapshot.Index != 8 || st.Snapshot.Term != 1 || st.LogBase != 5 || len(st.Entries) != 5 {
		t.Errorf("snapshot at %d, log after %d with %d entries, want 8, 5 and 5",
			st.Snapshot.Index, st.LogBase, len(st.Entries))
	}
	if got := n.Status(); got.LastIndex != 10 || got.Commit != 10 {
		t.Errorf("status changed: %+v", got)
	}
}

func TestFarBehindFollowerGetsSnapshot(t *testing.T) {
	for name, log := range map[string][]Entry{"empty log": nil, "conflicting log": logOf(1, 9, 9, 9, 9, 9, 9, 9)} {
		leader := elect(t, State{HardState: HardState{Term: 1}, Entries: logOf(1, 1, 1, 1, 1, 1)})
		leader.Step(ack(3, 2, 7))
		leader.Compact(6, []byte("state"), 0)

		cfg := testConfig(3)
		cfg.ID = 2
		follower := New(cfg, State{HardState: HardState{Term: 1}, Entries: log})
		exchange(leader, follower, tick(leader, testHeartbeatTicks))
		st := follower.State()
		if st.Snapshot.Index != 6 || string(st.Snapshot.Data) != "state" || follower.Status().LastIndex != 7 {
			t.Errorf("%s: snapshot at %d, last index %d, want 6 and 7",
				name, st.Snapshot.Index, follower.Status().LastIndex)
		}
	}
}

// leaderWithSnapshot returns a leader of term 2 whose log starts after entry 5,
// and which sends its snapshot in chunks of two bytes.
func leaderWithSnapshot(data string) *Node {
	cfg := testConfig(3)
	cfg.SnapshotChunk = 2
	n := New(cfg, State{HardState: HardState{Term: 1}, Entries: logOf(1, 1, 1, 1)})
	tick(n, testElectionTicks)
	n.Step(Message{Type: RequestVoteReply, From: 3, To: 1, Term: 2, Granted: true})
	n.Step(ack(3, 2, 5))
	n.Compact(5, []byte(data), 0)
	return n
}

// refusal is what an empty node 2 answers to a heartbeat after entry prev.
func refusal(prev uint64) Message {
	return Message{Type: AppendEntriesReply, From: 2, To: 1, Term: 2, PrevLogIndex: prev, ConflictIndex: 1}
}

func chunkAck(offset uint64) Message {
	return Message{Type: InstallSnapshotReply, From: 2, To: 1, Term: 2, SnapshotIndex: 5, Offset: offset}
}

// requireChunk checks that the only message is a chunk with this content.
func requireChunk(t *testing.T, rd Ready, offset uint64, data string, done bool) {
	t.Helper()
	if len(rd.Messages) != 1 {
		t.Fatalf("sent %+v, want one chunk", rd.Messages)
	}
	m := rd.Messages[0]
	if m.Type != InstallSnapshot || m.Offset != offset || string(m.Snapshot.Data) != data || m.Done != done {
		t.Fatalf("sent %+v with %+v, want %q at %d, done %v", m, m.Snapshot, data, offset, done)
	}
}

func TestSnapshotIsSentInChunks(t *testing.T) {
	leader := leaderWithSnapshot("state")
	requireChunk(t, leader.Step(refusal(4)), 0, "st", false)

	// Refusals only mean that the follower does not have all of it yet.
	if rd := leader.Step(refusal(5)); rd.Messages != nil {
		t.Errorf("sent %+v while a chunk is on its way", rd.Messages)
	}
	requireChunk(t, leader.Step(chunkAck(2)), 2, "at", false)
	if rd := leader.Step(chunkAck(2)); rd.Messages != nil {
		t.Errorf("a repeated answer made the leader send %+v", rd.Messages)
	}
	requireChunk(t, leader.Step(chunkAck(4)), 4, "e", true)

	// The follower has it all, and wants the entries after it.
	leader.Propose([]byte("x"))
	rd := leader.Step(ack(2, 2, 5))
	if len(rd.Messages) != 1 || rd.Messages[0].Type != AppendEntries || len(rd.Messages[0].Entries) != 1 {
		t.Errorf("sent %+v, want entry 6", rd.Messages)
	}
}

// While a large snapshot travels, the follower must keep hearing from the
// leader. Otherwise it stands for election and the transfer starts again, for
// ever.
func TestHeartbeatsContinueDuringSnapshot(t *testing.T) {
	leader := leaderWithSnapshot("state")
	leader.Step(refusal(4))
	rd := tick(leader, testHeartbeatTicks)
	for _, m := range rd {
		if m.To == 2 && (m.Type != AppendEntries || len(m.Entries) != 0 || m.PrevLogIndex != 5) {
			t.Errorf("sent %+v, want an empty heartbeat after entry 5", m)
		}
	}
	if len(rd) != 2 {
		t.Errorf("sent %d messages, want a heartbeat for each follower", len(rd))
	}
}

func TestLostChunkIsSentAgain(t *testing.T) {
	leader := leaderWithSnapshot("state")
	leader.Step(refusal(4))
	leader.Step(chunkAck(2))
	var again []Message
	for range chunkPatience {
		leader.Step(ack(3, 2, 5))
		for _, m := range tick(leader, testHeartbeatTicks) {
			if m.Type == InstallSnapshot {
				again = append(again, m)
			}
		}
	}
	if len(again) != 1 || again[0].Offset != 2 {
		t.Errorf("sent %+v, want the chunk at 2 once more", again)
	}
}

// A follower that restarts has lost the chunks it had collected.
func TestSnapshotStartsAgainAfterFollowerRestart(t *testing.T) {
	leader := leaderWithSnapshot("state")
	leader.Step(refusal(4))
	leader.Step(chunkAck(2))
	leader.Step(chunkAck(0))
	for range chunkPatience {
		leader.Step(ack(3, 2, 5))
		for _, m := range tick(leader, testHeartbeatTicks) {
			if m.Type == InstallSnapshot && m.Offset == 0 {
				return
			}
		}
	}
	t.Error("the leader did not start again")
}

func chunk(offset uint64, data string, done bool) Message {
	return Message{Type: InstallSnapshot, From: 2, To: 1, Term: 4, Offset: offset, Done: done,
		Snapshot: &Snapshot{Index: 3, Term: 2, Data: []byte(data)}}
}

func TestFollowerCollectsChunks(t *testing.T) {
	n := New(testConfig(3), State{HardState: HardState{Term: 4}})
	for _, step := range []struct {
		name string
		m    Message
		want uint64 // the offset the follower asks for next
	}{
		{"first", chunk(0, "ab", false), 2},
		{"repeated", chunk(0, "ab", false), 2},
		{"one is missing", chunk(4, "e", true), 2},
		{"second", chunk(2, "cd", false), 4},
	} {
		rd := n.Step(step.m)
		if rd.Snapshot != nil {
			t.Fatalf("%s: installed an incomplete snapshot", step.name)
		}
		requireMessages(t, rd.Messages, []Message{{
			Type: InstallSnapshotReply, From: 1, To: 2, Term: 4, SnapshotIndex: 3, Offset: step.want,
		}})
	}
	rd := n.Step(chunk(4, "e", true))
	if rd.Snapshot == nil || string(rd.Snapshot.Data) != "abcde" {
		t.Fatalf("installed %+v, want abcde", rd.Snapshot)
	}
	if m := rd.Messages[0]; m.Type != AppendEntriesReply || !m.Success || m.MatchIndex != 3 {
		t.Errorf("answered %+v, want success with match 3", m)
	}
}

// Two leaders may encode their stores differently, so their chunks must not be
// mixed.
func TestChunksOfDifferentLeadersAreNotMixed(t *testing.T) {
	n := New(testConfig(3), State{HardState: HardState{Term: 4}})
	n.Step(chunk(0, "ab", false))
	next := chunk(2, "cd", true)
	next.From, next.Term = 3, 5
	rd := n.Step(next)
	if rd.Snapshot != nil || rd.Messages[0].Offset != 0 {
		t.Errorf("installed %+v, answered %+v, want a request to start again", rd.Snapshot, rd.Messages)
	}
}

func TestInstallSnapshot(t *testing.T) {
	snap := Snapshot{Index: 3, Term: 2, Data: []byte("s")}
	tests := []struct {
		name         string
		start        State
		wantInstall  bool
		wantLogTerms []uint64
		wantMatch    uint64
	}{
		{"replaces a short log", State{Entries: logOf(1)}, true, nil, 3},
		{"replaces a conflicting log", State{Entries: logOf(1, 1, 1, 1)}, true, nil, 3},
		{"keeps entries after a matching one", State{Entries: logOf(1, 2, 2, 2)}, true, []uint64{1, 2, 2, 2}, 3},
		{"ignored if already applied", State{Snapshot: Snapshot{Index: 5, Term: 2}, LogBase: 5, LogBaseTerm: 2}, false, nil, 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.start.HardState.Term = 4
			n := New(testConfig(3), tt.start)
			rd := n.Step(Message{Type: InstallSnapshot, From: 2, To: 1, Term: 4, Snapshot: &snap, Done: true})
			if installed := rd.Snapshot != nil; installed != tt.wantInstall {
				t.Errorf("installed = %v, want %v", installed, tt.wantInstall)
			}
			if got := termsOf(n); !reflect.DeepEqual(got, tt.wantLogTerms) {
				t.Errorf("log %v, want %v", got, tt.wantLogTerms)
			}
			if m := rd.Messages[0]; !m.Success || m.MatchIndex != tt.wantMatch {
				t.Errorf("reply %+v, want success with match %d", m, tt.wantMatch)
			}
			if rd.Committed != nil {
				t.Errorf("handed out %+v, which the snapshot already covers", rd.Committed)
			}
		})
	}
}

func TestRestartContinuesFromState(t *testing.T) {
	n := newLeader(t)
	n.Propose([]byte("x"))
	n.Step(ack(2, 1, 2))
	again := New(testConfig(3), n.State())
	if !reflect.DeepEqual(again.State(), n.State()) {
		t.Errorf("state after restart %+v, want %+v", again.State(), n.State())
	}
}
