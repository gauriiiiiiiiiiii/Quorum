package sim

import (
	"strings"
	"testing"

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
	plan := testPlan(Fault{Kind: Drop, DropPercent: 100, From: 0, Until: 20 * Second})
	res := Run(1, plan, Options{})
	if res.Violation == nil || !strings.HasPrefix(res.Violation.Error(), StableLeader) {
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
