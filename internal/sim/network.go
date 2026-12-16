package sim

import (
	"fmt"
	"slices"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

// address is an end of a network link: a node or a client.
type address struct {
	client bool
	id     uint64
}

func nodeAddress(id raft.NodeID) address { return address{id: uint64(id)} }
func clientAddress(id uint64) address    { return address{client: true, id: id} }

func (a address) String() string {
	if a.client {
		return fmt.Sprintf("c%d", a.id)
	}
	return fmt.Sprintf("n%d", a.id)
}

type link struct{ from, to address }

// network decides the fate of each message. It holds no messages itself:
// those in flight are events in the queue.
type network struct {
	seed   uint64
	plan   Plan
	now    *Time
	active []bool // parallel to plan.Faults
	links  map[link]*dice
}

func newNetwork(seed uint64, plan Plan, now *Time) *network {
	return &network{seed: seed, plan: plan, now: now, active: make([]bool, len(plan.Faults)), links: map[link]*dice{}}
}

func (n *network) setFault(index int, active bool) { n.active[index] = active }

func (n *network) dice(l link) *dice {
	if n.links[l] == nil {
		n.links[l] = newDice(n.seed, fmt.Sprintf("net/%v>%v", l.from, l.to), n.now)
	}
	return n.links[l]
}

// transmit returns the delay of each copy of a message that will arrive:
// none if it is lost, two if it is duplicated. Random delays also reorder
// messages.
func (n *network) transmit(from, to address) []Time {
	r := n.dice(link{from, to}).roll()
	// Draw every number every time, needed or not, so that a fault that does
	// not hit this message does not change it either.
	first := between(r, n.plan.MinDelay, n.plan.MaxDelay)
	second := between(r, n.plan.MinDelay, n.plan.MaxDelay)
	dropRoll, duplicateRoll, spikeRoll, spikeSize := r.IntN(100), r.IntN(100), r.IntN(100), r.Float64()

	if dropRoll < n.worst(Drop).Percent {
		return nil
	}
	if spike := n.worst(DelaySpike); spikeRoll < spike.Percent {
		first += Time(spikeSize * float64(spike.Extra))
	}
	if duplicateRoll < n.worst(Duplicate).Percent {
		return []Time{first, first + second}
	}
	return []Time{first}
}

// worst returns the active fault of a kind with the highest rate, or a zero
// fault, which affects nothing.
func (n *network) worst(kind FaultKind) Fault {
	var worst Fault
	for i, f := range n.plan.Faults {
		if n.active[i] && f.Kind == kind && f.Percent > worst.Percent {
			worst = f
		}
	}
	return worst
}

// partitioned reports whether an active partition separates two nodes. It is
// asked on delivery, so a partition also cuts off messages in flight. Clients
// are never cut off: a client that can still reach a leader which has lost its
// followers is exactly the case that makes reads dangerous.
func (n *network) partitioned(a, b raft.NodeID) bool {
	for i, f := range n.plan.Faults {
		if n.active[i] && f.Kind == Partition && slices.Contains(f.Side, a) != slices.Contains(f.Side, b) {
			return true
		}
	}
	return false
}

// churning returns how long a new leader may live right now, or 0 if it is safe.
func (n *network) churning() Time {
	for i, f := range n.plan.Faults {
		if n.active[i] && f.Kind == LeaderChurn {
			return f.Extra
		}
	}
	return 0
}

// slowSync returns how much longer a sync on a node may take right now.
func (n *network) slowSync(id raft.NodeID) Time {
	var extra Time
	for i, f := range n.plan.Faults {
		if n.active[i] && f.Kind == SlowDisk && f.Node == id {
			extra = max(extra, f.Extra)
		}
	}
	return extra
}
