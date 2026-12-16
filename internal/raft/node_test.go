package raft

import (
	"reflect"
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/bugs"
)

const (
	testElectionTicks  = 10
	testHeartbeatTicks = 3
)

// fixedRand always returns the same number, so a test knows every timeout.
type fixedRand int

func (r fixedRand) IntN(n int) int { return int(r) % n }

// newTestNode returns node 1 of a cluster of the given size, with an election
// timeout of exactly testElectionTicks.
func newTestNode(size int, hs HardState) *Node {
	return New(testConfig(size), State{HardState: hs})
}

func testConfig(size int) Config {
	var peers []NodeID
	for id := NodeID(1); id <= NodeID(size); id++ {
		peers = append(peers, id)
	}
	return Config{
		ID: 1, Peers: peers,
		ElectionTicks: testElectionTicks, HeartbeatTicks: testHeartbeatTicks,
		Rand: fixedRand(0),
	}
}

// tick calls Tick count times and returns everything that was sent.
func tick(n *Node, count int) []Message {
	var sent []Message
	for range count {
		sent = append(sent, n.Tick().Messages...)
	}
	return sent
}

// newCandidate returns node 1 as a candidate in term 1.
func newCandidate(t *testing.T, size int) *Node {
	t.Helper()
	n := newTestNode(size, HardState{})
	tick(n, testElectionTicks)
	requireRole(t, n, Candidate, 1)
	return n
}

// newLeader returns node 1 as the leader of term 1 in a 3-node cluster.
func newLeader(t *testing.T) *Node {
	t.Helper()
	n := newCandidate(t, 3)
	n.Step(Message{Type: RequestVoteReply, From: 2, To: 1, Term: 1, Granted: true})
	requireRole(t, n, Leader, 1)
	return n
}

func requireRole(t *testing.T, n *Node, role Role, term uint64) {
	t.Helper()
	if s := n.Status(); s.Role != role || s.Term != term {
		t.Fatalf("got %v in term %d, want %v in term %d", s.Role, s.Term, role, term)
	}
}

func requireMessages(t *testing.T, got, want []Message) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("messages:\n got  %+v\n want %+v", got, want)
	}
}

func TestFollowerStartsElectionOnTimeout(t *testing.T) {
	n := newTestNode(3, HardState{Term: 4, VotedFor: 2})

	if sent := tick(n, testElectionTicks-1); sent != nil {
		t.Fatalf("sent %+v before the timeout", sent)
	}
	requireRole(t, n, Follower, 4)

	rd := n.Tick()
	requireRole(t, n, Candidate, 5)
	if rd.HardState == nil || *rd.HardState != (HardState{Term: 5, VotedFor: 1}) {
		t.Fatalf("hard state %+v, want term 5 with a vote for itself", rd.HardState)
	}
	requireMessages(t, rd.Messages, []Message{
		{Type: RequestVote, From: 1, To: 2, Term: 5},
		{Type: RequestVote, From: 1, To: 3, Term: 5},
	})
}

func TestElectionTimeoutIsRandomized(t *testing.T) {
	cfg := testConfig(3)
	cfg.Rand = fixedRand(7)
	n := New(cfg, State{})

	tick(n, testElectionTicks+6)
	requireRole(t, n, Follower, 0)
	tick(n, 1)
	requireRole(t, n, Candidate, 1)
}

func TestVoteRequest(t *testing.T) {
	tests := []struct {
		name                string
		state               HardState
		lastIndex, lastTerm uint64
		req                 Message
		wantGranted         bool
		wantState           HardState
	}{
		{
			name:  "first request in a new term is granted",
			state: HardState{Term: 1},
			req:   Message{From: 2, Term: 2}, wantGranted: true,
			wantState: HardState{Term: 2, VotedFor: 2},
		},
		{
			name:  "second candidate in the same term is refused",
			state: HardState{Term: 2, VotedFor: 2},
			req:   Message{From: 3, Term: 2}, wantGranted: false,
			wantState: HardState{Term: 2, VotedFor: 2},
		},
		{
			name:  "same candidate asking again is granted again",
			state: HardState{Term: 2, VotedFor: 2},
			req:   Message{From: 2, Term: 2}, wantGranted: true,
			wantState: HardState{Term: 2, VotedFor: 2},
		},
		{
			name:  "a vote in an old term does not block a new term",
			state: HardState{Term: 2, VotedFor: 2},
			req:   Message{From: 3, Term: 3}, wantGranted: true,
			wantState: HardState{Term: 3, VotedFor: 3},
		},
		{
			name:  "stale term is refused and told the current term",
			state: HardState{Term: 5},
			req:   Message{From: 2, Term: 4}, wantGranted: false,
			wantState: HardState{Term: 5},
		},
		{
			name:  "older last log term is refused even if the log is longer",
			state: HardState{Term: 5}, lastIndex: 3, lastTerm: 4,
			req: Message{From: 2, Term: 6, LastLogIndex: 9, LastLogTerm: 3}, wantGranted: false,
			wantState: HardState{Term: 6},
		},
		{
			name:  "same last log term but shorter log is refused",
			state: HardState{Term: 5}, lastIndex: 3, lastTerm: 4,
			req: Message{From: 2, Term: 6, LastLogIndex: 2, LastLogTerm: 4}, wantGranted: false,
			wantState: HardState{Term: 6},
		},
		{
			name:  "newer last log term is granted even if the log is shorter",
			state: HardState{Term: 5}, lastIndex: 3, lastTerm: 4,
			req: Message{From: 2, Term: 6, LastLogIndex: 1, LastLogTerm: 5}, wantGranted: true,
			wantState: HardState{Term: 6, VotedFor: 2},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := New(testConfig(3), State{HardState: tt.state, LogBase: tt.lastIndex, LogBaseTerm: tt.lastTerm})
			tt.req.Type, tt.req.To = RequestVote, 1

			rd := n.Step(tt.req)

			requireMessages(t, rd.Messages, []Message{{
				Type: RequestVoteReply, From: 1, To: tt.req.From,
				Term: tt.wantState.Term, Granted: tt.wantGranted,
			}})
			s := n.Status()
			if got := (HardState{Term: s.Term, VotedFor: s.VotedFor}); got != tt.wantState {
				t.Errorf("state %+v, want %+v", got, tt.wantState)
			}
			if changed := tt.state != tt.wantState; changed != (rd.HardState != nil) {
				t.Errorf("HardState in Ready = %+v, but changed = %v", rd.HardState, changed)
			}
		})
	}
}

// Only granting a vote resets the timer (Figure 2, Rules for Servers). If a
// refused request reset it too, a candidate that cannot win could keep better
// candidates from ever standing.
func TestElectionTimerOnVoteRequest(t *testing.T) {
	tests := []struct {
		name      string
		lastTerm  uint64
		wantReset bool
	}{
		{"granting resets the timer", 0, true},
		{"refusing does not reset the timer", 9, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := New(testConfig(3), State{LogBaseTerm: tt.lastTerm})
			tick(n, testElectionTicks-1)
			n.Step(Message{Type: RequestVote, From: 2, To: 1, Term: 1})
			tick(n, 1)
			if reset := n.Status().Role == Follower; reset != tt.wantReset {
				t.Errorf("timer reset = %v, want %v", reset, tt.wantReset)
			}
		})
	}
}

func TestHigherTermForcesStepDown(t *testing.T) {
	starts := map[string]func(*testing.T) *Node{
		"candidate": func(t *testing.T) *Node { return newCandidate(t, 3) },
		"leader":    newLeader,
	}
	for name, start := range starts {
		for _, typ := range []MsgType{RequestVoteReply, AppendEntriesReply} {
			t.Run(name+" on "+typ.String(), func(t *testing.T) {
				n := start(t)
				rd := n.Step(Message{Type: typ, From: 2, To: 1, Term: 7})
				requireRole(t, n, Follower, 7)
				if rd.HardState == nil || *rd.HardState != (HardState{Term: 7}) {
					t.Errorf("hard state %+v, want term 7 and no vote", rd.HardState)
				}
			})
		}
	}
}

func TestDeposedLeaderWaitsAFullTimeout(t *testing.T) {
	n := newLeader(t)
	tick(n, testElectionTicks-1)
	n.Step(Message{Type: AppendEntriesReply, From: 2, To: 1, Term: 2})
	tick(n, testElectionTicks-1)
	requireRole(t, n, Follower, 2)
	tick(n, 1)
	requireRole(t, n, Candidate, 3)
}

func TestCandidateNeedsMajority(t *testing.T) {
	tests := []struct {
		name  string
		size  int
		resps []Message
		want  Role
	}{
		{"3 nodes, one grant", 3, []Message{{From: 2, Granted: true}}, Leader},
		{"3 nodes, one refusal", 3, []Message{{From: 2}}, Candidate},
		{"5 nodes, one grant", 5, []Message{{From: 2, Granted: true}}, Candidate},
		{"5 nodes, two grants", 5, []Message{{From: 2, Granted: true}, {From: 3, Granted: true}}, Leader},
		{"5 nodes, the same grant twice", 5, []Message{{From: 2, Granted: true}, {From: 2, Granted: true}}, Candidate},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newCandidate(t, tt.size)
			for _, m := range tt.resps {
				m.Type, m.To, m.Term = RequestVoteReply, 1, 1
				n.Step(m)
			}
			requireRole(t, n, tt.want, 1)
		})
	}
}

func TestSingleNodeElectsItself(t *testing.T) {
	n := newTestNode(1, HardState{})
	tick(n, testElectionTicks)
	requireRole(t, n, Leader, 1)
}

func TestVotesFromAnOldTermDoNotCount(t *testing.T) {
	n := newCandidate(t, 3)
	tick(n, testElectionTicks)
	requireRole(t, n, Candidate, 2)
	n.Step(Message{Type: RequestVoteReply, From: 2, To: 1, Term: 1, Granted: true})
	requireRole(t, n, Candidate, 2)
}

func TestVotesAreForgottenBetweenElections(t *testing.T) {
	n := newCandidate(t, 5)
	n.Step(Message{Type: RequestVoteReply, From: 2, To: 1, Term: 1, Granted: true})
	tick(n, testElectionTicks)
	n.Step(Message{Type: RequestVoteReply, From: 3, To: 1, Term: 2, Granted: true})
	requireRole(t, n, Candidate, 2)
}

func TestLeaderSendsHeartbeats(t *testing.T) {
	// Nothing is acknowledged, so every heartbeat repeats the no-op.
	noop := []Entry{{Index: 1, Term: 1}}
	heartbeats := []Message{
		{Type: AppendEntries, From: 1, To: 2, Term: 1, Entries: noop},
		{Type: AppendEntries, From: 1, To: 3, Term: 1, Entries: noop},
	}
	n := newCandidate(t, 3)
	rd := n.Step(Message{Type: RequestVoteReply, From: 3, To: 1, Term: 1, Granted: true})
	requireMessages(t, rd.Messages, heartbeats) // at once, to stop other elections

	if sent := tick(n, testHeartbeatTicks-1); sent != nil {
		t.Fatalf("heartbeat sent early: %+v", sent)
	}
	requireMessages(t, tick(n, 1), heartbeats)
	requireMessages(t, tick(n, testHeartbeatTicks), heartbeats)
}

func TestHeartbeatResetsElectionTimer(t *testing.T) {
	n := newTestNode(3, HardState{Term: 1})
	for range 5 {
		tick(n, testElectionTicks-1)
		rd := n.Step(Message{Type: AppendEntries, From: 2, To: 1, Term: 1})
		requireMessages(t, rd.Messages, []Message{
			{Type: AppendEntriesReply, From: 1, To: 2, Term: 1, Success: true},
		})
	}
	requireRole(t, n, Follower, 1)
	if got := n.Status().Leader; got != 2 {
		t.Errorf("leader = %d, want 2", got)
	}
}

func TestStaleHeartbeatIsRefused(t *testing.T) {
	n := newTestNode(3, HardState{Term: 5})
	tick(n, testElectionTicks-1)
	rd := n.Step(Message{Type: AppendEntries, From: 2, To: 1, Term: 4})
	requireMessages(t, rd.Messages, []Message{{Type: AppendEntriesReply, From: 1, To: 2, Term: 5}})
	tick(n, 1)
	requireRole(t, n, Candidate, 6) // the timer was not reset
}

func TestCandidateYieldsToLeaderOfItsTerm(t *testing.T) {
	n := newCandidate(t, 3)
	n.Step(Message{Type: AppendEntries, From: 2, To: 1, Term: 1})
	requireRole(t, n, Follower, 1)
	if got := n.Status().VotedFor; got != 1 {
		t.Errorf("votedFor = %d, want 1: the term did not change, so the vote stands", got)
	}
}

func TestPlantedBugResetVoteSameTerm(t *testing.T) {
	cfg := testConfig(3)
	cfg.Bugs = bugs.Flags{ResetVoteSameTerm: true}
	n := New(cfg, State{HardState: HardState{Term: 1, VotedFor: 2}})
	n.Step(Message{Type: AppendEntries, From: 2, To: 1, Term: 1})
	rd := n.Step(Message{Type: RequestVote, From: 3, To: 1, Term: 1})
	if !rd.Messages[0].Granted {
		t.Error("the planted bug should allow a second vote in term 1")
	}
}

// A leader that cannot reach a majority steps down, so that its clients look
// for the new leader instead of waiting.
func TestLeaderWithoutMajorityStepsDown(t *testing.T) {
	n := newLeader(t)
	for range 5 { // one follower of three is enough
		n.Step(Message{Type: AppendEntriesReply, From: 2, To: 1, Term: 1, Success: true})
		tick(n, testElectionTicks)
	}
	requireRole(t, n, Leader, 1)
	tick(n, 2*testElectionTicks-1)
	requireRole(t, n, Follower, 1)
	if got := n.Status(); got.VotedFor != 1 || got.Leader != None {
		t.Errorf("status %+v, want the vote kept and no known leader", got)
	}
}
