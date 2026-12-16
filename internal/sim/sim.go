// Package sim runs a whole Raft cluster inside one thread. The simulator owns
// time, the network and every random choice, so a seed fully determines a run.
package sim

import (
	"fmt"

	"github.com/gauriiiiiiiiiiii/quorum/internal/bugs"
	"github.com/gauriiiiiiiiiiii/quorum/internal/check"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

// Timing of the simulated nodes. Election timeouts are 150 to 290 ms.
const (
	tickInterval   = 10 * Millisecond
	heartbeatTicks = 5
	electionTicks  = 15
)

// StableLeader is the check that, once faults stop, the cluster agrees on a
// leader within settleWithin and keeps it until the run ends.
const StableLeader = "stable-leader"

const settleWithin = 8 * Second

// Options change what is run or recorded, but are not part of the plan.
type Options struct {
	Bugs  bugs.Flags
	Trace bool // keep a readable trace
}

// Result is the outcome of one run.
type Result struct {
	Seed      uint64
	Nodes     int
	Violation error // nil if every check passed
	At        Time  // when the run stopped
	Events    int
	Hash      string   // equal hashes mean identical runs
	Trace     []string // only with Options.Trace
}

type simulation struct {
	plan   Plan
	queue  eventQueue
	now    Time
	nodes  []*raft.Node // nodes[i] has ID i+1
	net    *network
	trace  *trace
	checks *check.Election

	// The leader all nodes agree on, or None, and since when.
	agreed      raft.NodeID
	agreedSince Time
}

// RunSeed generates the plan for a seed and runs it. nodes is 3, 5, or 0 to
// let the seed choose.
func RunSeed(seed uint64, nodes int, opts Options) Result {
	return Run(seed, GeneratePlan(seed, nodes), opts)
}

// Run executes a plan until its end or the first violation.
func Run(seed uint64, plan Plan, opts Options) Result {
	s := newSimulation(seed, plan, opts)
	events := 0
	var violation error
	for violation == nil && s.queue.len() > 0 {
		e := s.queue.pop()
		if e.at > plan.End {
			s.now = plan.End
			violation = s.checkStableLeader()
			break
		}
		s.now = e.at
		events++
		violation = s.handle(e)
	}
	return Result{
		Seed: seed, Nodes: plan.Nodes, Violation: violation, At: s.now,
		Events: events, Hash: s.trace.sum(), Trace: s.trace.lines,
	}
}

func newSimulation(seed uint64, plan Plan, opts Options) *simulation {
	s := &simulation{
		plan:   plan,
		net:    newNetwork(seed, plan),
		trace:  newTrace(seed, plan, opts.Trace),
		checks: check.NewElection(),
	}
	var peers []raft.NodeID
	for i := range plan.Nodes {
		peers = append(peers, raft.NodeID(i+1))
	}
	for _, id := range peers {
		s.nodes = append(s.nodes, raft.New(raft.Config{
			ID: id, Peers: peers,
			ElectionTicks: electionTicks, HeartbeatTicks: heartbeatTicks,
			Rand: stream(seed, fmt.Sprintf("node/%d/timeout", id)),
			Bugs: opts.Bugs,
		}, raft.Restored{}))
		// Real nodes do not tick in step, so start each at a random phase.
		phase := between(stream(seed, fmt.Sprintf("node/%d/phase", id)), 0, tickInterval-1)
		s.queue.push(event{at: phase, kind: evTick, node: id})
	}
	for i, f := range plan.Faults {
		s.queue.push(event{at: f.From, kind: evFaultStart, fault: i})
		s.queue.push(event{at: f.Until, kind: evFaultEnd, fault: i})
	}
	return s
}

func (s *simulation) handle(e event) error {
	switch e.kind {
	case evFaultStart, evFaultEnd:
		s.net.setFault(e.fault, e.kind == evFaultStart)
		s.trace.fault(e, s.plan.Faults[e.fault])
		return nil
	case evTick:
		s.queue.push(event{at: e.at + tickInterval, kind: evTick, node: e.node})
	case evDeliver:
		if s.net.partitioned(e.msg.From, e.msg.To) {
			s.trace.lost(e.at, e.msg, "partition")
			return nil
		}
	}
	return s.runNode(e)
}

// runNode feeds a tick or a message to a node, then checks and carries out
// what the node asked for.
func (s *simulation) runNode(e event) error {
	node := s.nodes[e.node-1]
	before := node.Status()
	var rd raft.Ready
	if e.kind == evTick {
		rd = node.Tick()
	} else {
		rd = node.Step(e.msg)
	}
	after := node.Status()
	s.trace.nodeEvent(e, before, after)

	if err := s.checks.OnStatus(after); err != nil {
		return err
	}
	for _, m := range rd.Messages {
		if err := s.checks.OnSend(m); err != nil {
			return err
		}
		s.send(m)
	}
	s.updateAgreement()
	return nil
}

func (s *simulation) send(m raft.Message) {
	delay, ok := s.net.transmit(m)
	if !ok {
		s.trace.lost(s.now, m, "dropped")
		return
	}
	s.queue.push(event{at: s.now + delay, kind: evDeliver, node: m.To, msg: m})
}

// updateAgreement notes when the nodes start or stop agreeing on a leader.
func (s *simulation) updateAgreement() {
	first := s.nodes[0].Status()
	leader := first.Leader
	for _, n := range s.nodes[1:] {
		if st := n.Status(); st.Term != first.Term || st.Leader != leader {
			leader = raft.None
			break
		}
	}
	if leader != s.agreed {
		s.agreed, s.agreedSince = leader, s.now
	}
}

func (s *simulation) checkStableLeader() error {
	if s.agreed == raft.None {
		return fmt.Errorf("%s: no agreed leader at the end, %v after faults stopped",
			StableLeader, s.plan.End-s.plan.CalmAt)
	}
	if s.agreedSince > s.plan.CalmAt+settleWithin {
		return fmt.Errorf("%s: n%d was agreed on only at %v, faults stopped at %v",
			StableLeader, s.agreed, s.agreedSince, s.plan.CalmAt)
	}
	return nil
}
