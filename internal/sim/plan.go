package sim

import (
	"fmt"
	"math/rand/v2"

	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

// Plan is everything about a run that is decided before it starts: the
// cluster, what will go wrong, and what the clients will do. Being plain data,
// it can be printed, saved, cut down and run again.
type Plan struct {
	Nodes              int
	MinDelay, MaxDelay Time // one-way message delay
	MinSync, MaxSync   Time // duration of a disk sync

	MaxEntries    int  // per AppendEntries
	SnapshotEvery int  // applied entries between snapshots, 0 for never
	KeepEntries   int  // entries kept after a snapshot
	SnapshotChunk int  // bytes of a snapshot per message, 0 for the default
	TornWrites    bool // a crash may leave part of an unsynced write
	Buggify       bool // take rare legal paths in the code under test

	CalmAt  Time // every fault has ended by now
	End     Time
	Faults  []Fault
	Clients [][]ClientOp // one list per client
}

// ClientOp is one operation a client will perform. For a CAS the client fills
// in the expected value when it gets there.
type ClientOp struct {
	At      Time // when to start, or later if the previous one is not done
	Command kv.Command
}

// Validate reports what keeps a plan from being run. Generated plans are always
// fine. A saved one may have been edited by hand.
func (p Plan) Validate() error {
	switch {
	case p.Nodes < 1:
		return fmt.Errorf("%d nodes", p.Nodes)
	case p.End <= 0:
		return fmt.Errorf("it ends at %v", p.End)
	case p.MinDelay < 0 || p.MaxDelay < p.MinDelay:
		return fmt.Errorf("message delays from %v to %v", p.MinDelay, p.MaxDelay)
	case p.MinSync < 0 || p.MaxSync < p.MinSync:
		return fmt.Errorf("disk syncs from %v to %v", p.MinSync, p.MaxSync)
	case p.MaxEntries < 0 || p.SnapshotEvery < 0 || p.KeepEntries < 0 || p.SnapshotChunk < 0:
		return fmt.Errorf("a negative number of entries or bytes")
	}
	for i, f := range p.Faults {
		switch {
		case faultNames[f.Kind] == "":
			return fmt.Errorf("fault %d has no kind", i+1)
		case f.From < 0 || f.Until < f.From:
			return fmt.Errorf("fault %d lasts from %v to %v", i+1, f.From, f.Until)
		case f.Node > raft.NodeID(p.Nodes):
			return fmt.Errorf("fault %d is on node %d of %d", i+1, f.Node, p.Nodes)
		case f.Extra < 0:
			return fmt.Errorf("fault %d has a negative Extra", i+1)
		}
	}
	for c, ops := range p.Clients {
		for i, op := range ops {
			if op.Command.Op < kv.Get || op.Command.Op > kv.CAS {
				return fmt.Errorf("operation %d of client %d is of an unknown type", i+1, c+1)
			}
		}
	}
	return nil
}

type FaultKind uint8

const (
	Partition   FaultKind = iota + 1 // the nodes in Side cannot talk to the others
	Drop                             // Percent of messages are lost
	Duplicate                        // Percent of messages arrive twice
	DelaySpike                       // Percent of messages take up to Extra longer
	SlowDisk                         // syncs on Node take up to Extra longer
	Crash                            // Node is down; with Node 0, whoever leads at From
	CrashOnSync                      // Percent of disk syncs end in a crash halfway
	LeaderChurn                      // every new leader crashes within Extra
)

var faultNames = map[FaultKind]string{
	Partition: "partition", Drop: "drop", Duplicate: "duplicate",
	DelaySpike: "delay-spike", SlowDisk: "slow-disk", Crash: "crash",
	CrashOnSync: "crash-on-sync", LeaderChurn: "leader-churn",
}

func (k FaultKind) String() string { return faultNames[k] }

// MarshalText and UnmarshalText make saved plans readable.
func (k FaultKind) MarshalText() ([]byte, error) { return []byte(faultNames[k]), nil }

func (k *FaultKind) UnmarshalText(text []byte) error {
	for kind := Partition; kind <= LeaderChurn; kind++ {
		if faultNames[kind] == string(text) {
			*k = kind
			return nil
		}
	}
	return fmt.Errorf("unknown fault kind %q", text)
}

// Fault is active from From until Until. Faults may overlap.
type Fault struct {
	Kind        FaultKind
	From, Until Time
	Side        []raft.NodeID `json:",omitempty"`
	Node        raft.NodeID   `json:",omitempty"`
	Percent     int           `json:",omitempty"`
	Extra       Time          `json:",omitempty"`
}

func (f Fault) String() string {
	switch f.Kind {
	case Partition:
		return fmt.Sprintf("partition %v from the rest", f.Side)
	case Drop:
		return fmt.Sprintf("drop %d%% of messages", f.Percent)
	case Duplicate:
		return fmt.Sprintf("duplicate %d%% of messages", f.Percent)
	case DelaySpike:
		return fmt.Sprintf("delay %d%% of messages by up to %v", f.Percent, f.Extra)
	case SlowDisk:
		return fmt.Sprintf("slow disk on n%d, up to %v", f.Node, f.Extra)
	case Crash:
		if f.Node == raft.None {
			return "crash the leader"
		}
		return fmt.Sprintf("crash n%d", f.Node)
	case CrashOnSync:
		return fmt.Sprintf("crash during %d%% of disk syncs", f.Percent)
	case LeaderChurn:
		return fmt.Sprintf("crash every new leader within %v", f.Extra)
	}
	return f.Kind.String()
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
		Nodes:         nodes,
		MinDelay:      Millisecond,
		MaxDelay:      between(r, 2*Millisecond, 40*Millisecond),
		MinSync:       100,
		MaxSync:       between(r, Millisecond, 10*Millisecond),
		MaxEntries:    pick(r, 1, 1, 2, 8, 64),
		SnapshotEvery: pick(r, 0, 5, 10, 20, 40),
		KeepEntries:   r.IntN(10),
		TornWrites:    r.IntN(2) == 0,
		Buggify:       r.IntN(2) == 0,
		CalmAt:        chaosLength,
		End:           chaosLength + calmLength,
	}
	// Snapshots are a few hundred bytes here, so most of these split them.
	p.SnapshotChunk = pick(stream(seed, "plan/snapshot-chunk"), 16, 64, 256, 4096)
	p.Faults = randomFaults(stream(seed, "plan/faults"), nodes)
	clients := 3 + r.IntN(3)
	keys := 1 + r.IntN(3)
	for c := 1; c <= clients; c++ {
		p.Clients = append(p.Clients, randomOps(stream(seed, fmt.Sprintf("plan/client/%d", c)), c, keys))
	}
	return p
}

func pick(r *rand.Rand, choices ...int) int { return choices[r.IntN(len(choices))] }

func randomFaults(r *rand.Rand, nodes int) []Fault {
	var faults []Fault
	add := func(most int, longest Time, fill func(*Fault)) {
		for range r.IntN(most + 1) {
			var f Fault
			f.From = between(r, 0, chaosLength-Second)
			f.Until = min(f.From+between(r, 50*Millisecond, longest), chaosLength)
			fill(&f)
			faults = append(faults, f)
		}
	}
	anyNode := func() raft.NodeID { return raft.NodeID(1 + r.IntN(nodes)) }

	add(4, 3*Second, func(f *Fault) { f.Kind, f.Side = Partition, randomSide(r, nodes) })
	add(3, 3*Second, func(f *Fault) { f.Kind, f.Percent = Drop, 5+r.IntN(56) })
	add(2, 3*Second, func(f *Fault) { f.Kind, f.Percent = Duplicate, 5+r.IntN(46) })
	add(2, 3*Second, func(f *Fault) {
		f.Kind, f.Percent, f.Extra = DelaySpike, 5+r.IntN(26), between(r, 100*Millisecond, Second)
	})
	add(2, 3*Second, func(f *Fault) {
		f.Kind, f.Node, f.Extra = SlowDisk, anyNode(), between(r, 20*Millisecond, 400*Millisecond)
	})
	add(6, 2*Second, func(f *Fault) {
		f.Kind = Crash
		if r.IntN(2) == 0 {
			f.Node = anyNode()
		}
	})
	add(2, 3*Second, func(f *Fault) { f.Kind, f.Percent = CrashOnSync, 2+r.IntN(14) })
	add(3, 9*Second, func(f *Fault) {
		f.Kind, f.Extra = LeaderChurn, between(r, 10*Millisecond, 100*Millisecond)
	})
	return faults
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

func randomOps(r *rand.Rand, client, keys int) []ClientOp {
	var ops []ClientOp
	var at Time
	for i := range 10 + r.IntN(31) {
		cmd := kv.Command{Key: fmt.Sprintf("k%d", 1+r.IntN(keys))}
		switch roll := r.IntN(100); {
		case roll < 40:
			cmd.Op = kv.Get
		case roll < 70:
			cmd.Op = kv.Put
		case roll < 90:
			cmd.Op = kv.CAS
		default:
			cmd.Op = kv.Delete
		}
		if cmd.Op == kv.Put || cmd.Op == kv.CAS {
			// Every value is unique, so a read shows which write it saw.
			cmd.Value = fmt.Sprintf("c%d-%d", client, i+1)
		}
		at += between(r, 0, 500*Millisecond)
		ops = append(ops, ClientOp{At: at, Command: cmd})
	}
	return ops
}
