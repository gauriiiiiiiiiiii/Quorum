package sim

import (
	"fmt"
	"math/rand/v2"
	"slices"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

type link struct{ from, to raft.NodeID }

// network decides the fate of each message. It holds no messages itself:
// those in flight are events in the queue.
type network struct {
	plan   Plan
	active []bool // parallel to plan.Faults
	links  map[link]*rand.Rand
}

func newNetwork(seed uint64, plan Plan) *network {
	n := &network{plan: plan, active: make([]bool, len(plan.Faults)), links: map[link]*rand.Rand{}}
	for from := raft.NodeID(1); from <= raft.NodeID(plan.Nodes); from++ {
		for to := raft.NodeID(1); to <= raft.NodeID(plan.Nodes); to++ {
			n.links[link{from, to}] = stream(seed, fmt.Sprintf("net/%d>%d", from, to))
		}
	}
	return n
}

func (n *network) setFault(index int, active bool) { n.active[index] = active }

// transmit returns how long a message takes, or ok=false if it is lost. Random
// delays also reorder messages.
func (n *network) transmit(m raft.Message) (delay Time, ok bool) {
	r := n.links[link{m.From, m.To}]
	// Draw both numbers every time, needed or not. Then adding or removing a
	// fault does not shift the draws for later messages on this link.
	delay = between(r, n.plan.MinDelay, n.plan.MaxDelay)
	roll := r.IntN(100)
	return delay, roll >= n.dropPercent()
}

// dropPercent is the highest rate among active drop faults.
func (n *network) dropPercent() int {
	highest := 0
	for i, f := range n.plan.Faults {
		if n.active[i] && f.Kind == Drop {
			highest = max(highest, f.DropPercent)
		}
	}
	return highest
}

// partitioned reports whether an active partition separates a and b. It is
// asked on delivery, so a partition also cuts off messages in flight.
func (n *network) partitioned(a, b raft.NodeID) bool {
	for i, f := range n.plan.Faults {
		if n.active[i] && f.Kind == Partition && slices.Contains(f.Side, a) != slices.Contains(f.Side, b) {
			return true
		}
	}
	return false
}
