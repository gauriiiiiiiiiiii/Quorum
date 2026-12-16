package sim

import (
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

func testPlan(faults ...Fault) Plan {
	return Plan{
		Nodes: 3, MinDelay: 5 * Millisecond, MaxDelay: 20 * Millisecond,
		MinSync: 100, MaxSync: 5 * Millisecond,
		CalmAt: 10 * Second, End: 20 * Second, Faults: faults,
	}
}

func newTestNetwork(faults ...Fault) *network { return newNetwork(1, testPlan(faults...), new(Time)) }

func send(n *network) []Time { return n.transmit(nodeAddress(1), nodeAddress(2)) }

func TestNetworkDelayStaysInRange(t *testing.T) {
	n := newTestNetwork()
	seen := map[Time]bool{}
	for range 1000 {
		delays := send(n)
		if len(delays) != 1 {
			t.Fatalf("%d copies delivered with no fault active", len(delays))
		}
		d := delays[0]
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
		n := newTestNetwork(Fault{Kind: Drop, Percent: tt.percent})
		n.setFault(0, true)
		delivered := 0
		for range 1000 {
			delivered += len(send(n))
		}
		if delivered < tt.min || delivered > tt.max {
			t.Errorf("%d%% drop: delivered %d of 1000, want %d..%d", tt.percent, delivered, tt.min, tt.max)
		}
		n.setFault(0, false)
		if len(send(n)) != 1 {
			t.Errorf("%d%% drop: still dropping after the fault ended", tt.percent)
		}
	}
}

// The shrinker removes faults and reruns. Delays must not shift when it does.
func TestDropFaultDoesNotShiftDelays(t *testing.T) {
	clean := newTestNetwork()
	lossy := newTestNetwork(Fault{Kind: Drop, Percent: 50})
	lossy.setFault(0, true)
	for i := range 200 {
		want, got := send(clean), send(lossy)
		if len(got) > 0 && got[0] != want[0] {
			t.Fatalf("message %d: delay %v, want %v", i, got, want)
		}
	}
}

func TestPartitionSeparatesSidesAndHeals(t *testing.T) {
	n := newTestNetwork(Fault{Kind: Partition, Side: []raft.NodeID{1, 2}})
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

func TestDuplicateAndDelaySpike(t *testing.T) {
	n := newTestNetwork(
		Fault{Kind: Duplicate, Percent: 100},
		Fault{Kind: DelaySpike, Percent: 100, Extra: Second},
	)
	n.setFault(0, true)
	if got := send(n); len(got) != 2 || got[1] <= got[0] {
		t.Errorf("delays %v, want two copies, one after the other", got)
	}
	n.setFault(0, false)
	n.setFault(1, true)
	var slowest Time
	for range 100 {
		slowest = max(slowest, send(n)[0])
	}
	if slowest < 500*Millisecond {
		t.Errorf("slowest message took %v, want a spike", slowest)
	}
}

func TestSlowDiskAffectsOneNode(t *testing.T) {
	n := newTestNetwork(Fault{Kind: SlowDisk, Node: 2, Extra: Second})
	n.setFault(0, true)
	if n.slowSync(1) != 0 || n.slowSync(2) != Second {
		t.Errorf("extra sync time: n1 %v, n2 %v", n.slowSync(1), n.slowSync(2))
	}
}
