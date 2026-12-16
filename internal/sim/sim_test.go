package sim

import (
	"strings"
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/check"
	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

func TestHealthyClusterElectsAStableLeader(t *testing.T) {
	res := Run(1, testPlan(), Options{})
	if res.Violation != nil {
		t.Fatal(res.Violation)
	}
	if res.At != 20*Second {
		t.Errorf("run ended at %v, want 20s", res.At)
	}
}

// Proves the liveness check can fail: a network that never heals.
func TestNoStableLeaderIsReported(t *testing.T) {
	plan := testPlan(Fault{Kind: Drop, Percent: 100, From: 0, Until: 20 * Second})
	res := Run(1, plan, Options{})
	if check.Name(res.Violation) != StableLeader {
		t.Fatalf("got %v, want a %q violation", res.Violation, StableLeader)
	}
}

// Cuts each node off in turn, so whichever one leads, it gets isolated.
func TestIsolatedLeaderIsReplaced(t *testing.T) {
	plan := testPlan(
		Fault{Kind: Partition, Side: []raft.NodeID{1}, From: 2 * Second, Until: 4 * Second},
		Fault{Kind: Partition, Side: []raft.NodeID{2}, From: 4 * Second, Until: 6 * Second},
		Fault{Kind: Partition, Side: []raft.NodeID{3}, From: 6 * Second, Until: 8 * Second},
	)
	res := Run(1, plan, Options{Trace: true})
	if res.Violation != nil {
		t.Fatal(res.Violation)
	}
	if wins := strings.Count(strings.Join(res.Trace, "\n"), "->leader"); wins < 2 {
		t.Errorf("%d elections won, want at least 2", wins)
	}
}

func TestTraceDoesNotChangeTheRun(t *testing.T) {
	plan := GeneratePlan(3, 0)
	quiet, traced := Run(3, plan, Options{}), Run(3, plan, Options{Trace: true})
	if quiet.Hash != traced.Hash {
		t.Error("recording a readable trace changed the run")
	}
	if len(quiet.Trace) != 0 || len(traced.Trace) == 0 {
		t.Errorf("trace lines: %d without the option, %d with it", len(quiet.Trace), len(traced.Trace))
	}
}

func TestHashDependsOnSeed(t *testing.T) {
	if Run(1, testPlan(), Options{}).Hash == Run(2, testPlan(), Options{}).Hash {
		t.Error("seeds 1 and 2 gave the same hash for the same plan")
	}
}

func TestClientsAreServed(t *testing.T) {
	plan := testPlan()
	put := ClientOp{At: Second, Command: kv.Command{Op: kv.Put, Key: "k", Value: "v"}}
	get := ClientOp{At: 2 * Second, Command: kv.Command{Op: kv.Get, Key: "k"}}
	plan.Clients = [][]ClientOp{{put, get}, {get, put}}
	res := Run(1, plan, Options{})
	if res.Violation != nil || res.Ops != 4 {
		t.Errorf("%d operations completed, want 4; violation %v", res.Ops, res.Violation)
	}
}

// A cluster without a majority must not answer, and the run must say so.
func TestUnansweredClientIsReported(t *testing.T) {
	plan := testPlan(Fault{Kind: Drop, Percent: 100, Until: 20 * Second})
	plan.Clients = [][]ClientOp{{{Command: kv.Command{Op: kv.Put, Key: "k", Value: "v"}}}}
	s := newSimulation(1, plan, Options{})
	for s.now < plan.End {
		e := s.queue.pop()
		s.now = e.at
		s.handle(e)
	}
	if err := s.checkClients(); check.Name(err) != ClientProgress {
		t.Errorf("got %v, want a %q violation", err, ClientProgress)
	}
}

// A node that is cut off until the end stays behind, and the run must say so.
func TestNodeLeftBehindIsReported(t *testing.T) {
	plan := testPlan(Fault{Kind: Partition, Side: []raft.NodeID{3}, Until: 20 * Second})
	s := newSimulation(1, plan, Options{})
	for s.now < plan.CalmAt+settleWithin {
		e := s.queue.pop()
		s.now = e.at
		s.handle(e)
	}
	s.settledCommit = s.highestCommit()
	if err := s.checkCatchUp(); check.Name(err) != CatchUp {
		t.Errorf("got %v, want a %q violation", err, CatchUp)
	}
}

func TestCrashedLeaderRecovers(t *testing.T) {
	plan := testPlan(
		Fault{Kind: Crash, From: 2 * Second, Until: 4 * Second},
		Fault{Kind: Crash, From: 5 * Second, Until: 6 * Second},
		Fault{Kind: Crash, Node: 1, From: 7 * Second, Until: 8 * Second},
		Fault{Kind: Crash, Node: 2, From: 7 * Second, Until: 8 * Second},
		Fault{Kind: Crash, Node: 3, From: 7 * Second, Until: 8 * Second},
	)
	for range 20 {
		plan.Clients = append(plan.Clients, []ClientOp{
			{At: Second, Command: kv.Command{Op: kv.Put, Key: "k", Value: "a"}},
			{At: 9 * Second, Command: kv.Command{Op: kv.Get, Key: "k"}},
		})
	}
	res := Run(1, plan, Options{Trace: true})
	if res.Violation != nil || res.Ops != 40 {
		t.Fatalf("%d operations completed, want 40; violation %v", res.Ops, res.Violation)
	}
	trace := strings.Join(res.Trace, "\n")
	if got := strings.Count(trace, "  restarted"); got != 5 {
		t.Errorf("%d restarts in the trace, want 5", got)
	}
}
