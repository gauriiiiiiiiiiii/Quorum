package sim

import (
	"fmt"
	"math/rand/v2"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

// Plan is everything that will go wrong in a run, decided before it starts.
// Being plain data, it can be printed, edited and run again.
type Plan struct {
	Nodes              int
	MinDelay, MaxDelay Time // one-way message delay
	CalmAt             Time // every fault has ended by now
	End                Time
	Faults             []Fault
}

type FaultKind uint8

const (
	Partition FaultKind = iota + 1 // Side cannot talk to the other nodes
	Drop                           // each message is lost with DropPercent
)

// Fault is active from From until Until. Faults may overlap.
type Fault struct {
	Kind        FaultKind
	From, Until Time
	Side        []raft.NodeID // Partition
	DropPercent int           // Drop
}

func (f Fault) String() string {
	if f.Kind == Partition {
		return fmt.Sprintf("partition %v from the rest", f.Side)
	}
	return fmt.Sprintf("drop %d%% of messages", f.DropPercent)
}

const (
	chaosLength = 10 * Second
	calmLength  = 10 * Second
)

// GeneratePlan derives a plan from a seed. nodes is 3 or 5, or 0 to let the
// seed choose. Rates and counts are drawn per plan, so that different seeds
// stress different things.
func GeneratePlan(seed uint64, nodes int) Plan {
	r := stream(seed, "plan")
	picked := 3 + 2*r.IntN(2)
	if nodes == 0 {
		nodes = picked
	}
	p := Plan{
		Nodes:    nodes,
		MinDelay: Millisecond,
		MaxDelay: between(r, 2*Millisecond, 40*Millisecond),
		CalmAt:   chaosLength,
		End:      chaosLength + calmLength,
	}
	for range r.IntN(5) {
		f := faultWindow(r, Partition)
		f.Side = randomSide(r, nodes)
		p.Faults = append(p.Faults, f)
	}
	for range r.IntN(4) {
		f := faultWindow(r, Drop)
		f.DropPercent = 5 + r.IntN(56)
		p.Faults = append(p.Faults, f)
	}
	return p
}

func faultWindow(r *rand.Rand, kind FaultKind) Fault {
	from := between(r, 0, chaosLength-Second)
	length := between(r, 200*Millisecond, 3*Second)
	return Fault{Kind: kind, From: from, Until: min(from+length, chaosLength)}
}

// randomSide picks a group that is neither empty nor the whole cluster.
func randomSide(r *rand.Rand, nodes int) []raft.NodeID {
	members := 1 + r.IntN(1<<nodes-2) // bit i set: node i+1 is in the group
	var side []raft.NodeID
	for i := range nodes {
		if members&(1<<i) != 0 {
			side = append(side, raft.NodeID(i+1))
		}
	}
	return side
}
