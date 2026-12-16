package sim

import (
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

func testPlan(faults ...Fault) Plan {
	return Plan{
		Nodes: 3, MinDelay: 5 * Millisecond, MaxDelay: 20 * Millisecond,
		CalmAt: 10 * Second, End: 20 * Second, Faults: faults,
	}
}

func TestNetworkDelayStaysInRange(t *testing.T) {
	n := newNetwork(1, testPlan())
	seen := map[Time]bool{}
	for range 1000 {
		d, ok := n.transmit(raft.Message{From: 1, To: 2})
		if !ok {
			t.Fatal("message dropped with no fault active")
		}
		if d < 5*Millisecond || d > 20*Millisecond {
			t.Fatalf("delay %v out of range", d)
		}
		seen[d] = true
	}
	if len(seen) < 100 {
		t.Errorf("only %d distinct delays", len(seen))
	}
}

func TestNetworkDropRate(t *testing.T) {
	for _, tt := range []struct{ percent, min, max int }{{100, 0, 0}, {30, 600, 800}} {
		n := newNetwork(1, testPlan(Fault{Kind: Drop, DropPercent: tt.percent}))
		n.setFault(0, true)
		delivered := 0
		for range 1000 {
			if _, ok := n.transmit(raft.Message{From: 1, To: 2}); ok {
				delivered++
			}
		}
		if delivered < tt.min || delivered > tt.max {
			t.Errorf("%d%% drop: delivered %d of 1000, want %d..%d", tt.percent, delivered, tt.min, tt.max)
		}
		n.setFault(0, false)
		if _, ok := n.transmit(raft.Message{From: 1, To: 2}); !ok {
			t.Errorf("%d%% drop: still dropping after the fault ended", tt.percent)
		}
	}
}

// The shrinker removes faults and reruns. Delays must not shift when it does.
func TestDropFaultDoesNotShiftDelays(t *testing.T) {
	clean := newNetwork(1, testPlan())
	lossy := newNetwork(1, testPlan(Fault{Kind: Drop, DropPercent: 50}))
	lossy.setFault(0, true)
	for i := range 200 {
		want, _ := clean.transmit(raft.Message{From: 1, To: 2})
		if got, ok := lossy.transmit(raft.Message{From: 1, To: 2}); ok && got != want {
			t.Fatalf("message %d: delay %v, want %v", i, got, want)
		}
	}
}

func TestPartitionSeparatesSidesAndHeals(t *testing.T) {
	n := newNetwork(1, testPlan(Fault{Kind: Partition, Side: []raft.NodeID{1, 2}}))
	if n.partitioned(1, 3) {
		t.Error("partitioned before the fault started")
	}
	n.setFault(0, true)
	for _, tt := range []struct {
		a, b raft.NodeID
		want bool
	}{{1, 2, false}, {1, 3, true}, {3, 1, true}, {2, 3, true}} {
		if got := n.partitioned(tt.a, tt.b); got != tt.want {
			t.Errorf("partitioned(%d, %d) = %v, want %v", tt.a, tt.b, got, tt.want)
		}
	}
	n.setFault(0, false)
	if n.partitioned(1, 3) {
		t.Error("still partitioned after the fault ended")
	}
}
