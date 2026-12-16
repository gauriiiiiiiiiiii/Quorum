// Package sim runs a whole cluster, with its clients, inside one thread. The
// simulator owns time, the network, the disks and every random choice, so a
// seed fully determines a run.
package sim

import (
	"fmt"

	"github.com/gauriiiiiiiiiiii/quorum/internal/bugs"
	"github.com/gauriiiiiiiiiiii/quorum/internal/check"
	"github.com/gauriiiiiiiiiiii/quorum/internal/driver"
	"github.com/gauriiiiiiiiiiii/quorum/internal/env"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

// Checks made here. All are about liveness: once faults stop, things must
// work again within settleWithin.
const (
	// StableLeader: all nodes agree on a leader and keep it until the end.
	StableLeader = "stable-leader"
	// CatchUp: no node stays behind. The end of the run leaves it a little more
	// time for entries committed just before settleWithin was over.
	CatchUp = "catch-up"
	// ClientProgress: every request is answered.
	ClientProgress = "client-progress"
)

const settleWithin = 8 * Second

// Options change what is run or recorded, but are not part of the plan.
type Options struct {
	Bugs  bugs.Flags
	Trace bool // keep a readable trace
	Steps int  // stop after this many events, 0 for no limit
}

// Result is the outcome of one run.
type Result struct {
	Seed      uint64
	Nodes     int
	Violation error // nil if every check passed
	At        Time  // when the run stopped
	Events    int
	Cut       bool     // stopped by Options.Steps, so the final checks never ran
	Ops       int      // client operations completed
	Hash      string   // equal hashes mean identical runs
	Trace     []string // only with Options.Trace
}

type simulation struct {
	seed    uint64
	plan    Plan
	options Options

	queue   eventQueue
	now     Time
	hosts   []*host      // hosts[i] has ID i+1
	clients []*simClient // clients[i] has ID i+1
	net     *network
	trace   *trace
	crashed []*host // crashed[i] was taken down by plan.Faults[i]

	election    *check.Election
	replication *check.Replication
	violation   error // the first one

	// The leader all nodes agree on, or None, and since when.
	agreed      raft.NodeID
	agreedSince Time

	// The highest commit index once settleWithin is over.
	settledCommit uint64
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
	cut := false
	for s.violation == nil && !cut {
		e := s.queue.pop() // never empty: nodes tick for ever
		if e.at > plan.End {
			s.now = plan.End
			s.report(s.checkStableLeader())
			s.report(s.checkCatchUp())
			s.report(s.checkClients())
			break
		}
		s.now = e.at
		events++
		s.handle(e)
		if s.settledCommit == 0 && s.now >= plan.CalmAt+settleWithin {
			s.settledCommit = s.highestCommit()
		}
		cut = events == opts.Steps
	}
	return Result{
		Seed: seed, Nodes: plan.Nodes, Violation: s.violation, At: s.now,
		Events: events, Cut: cut && s.violation == nil, Ops: s.completedOps(), Hash: s.trace.sum(), Trace: s.trace.lines,
	}
}

func newSimulation(seed uint64, plan Plan, opts Options) *simulation {
	s := &simulation{
		seed: seed, plan: plan, options: opts,
		trace:       newTrace(seed, plan, opts.Trace),
		crashed:     make([]*host, len(plan.Faults)),
		election:    check.NewElection(),
		replication: check.NewReplication(),
	}
	s.net = newNetwork(seed, plan, &s.now)
	// Keep one event in the queue past the end, whatever the nodes do.
	s.queue.push(event{at: plan.End + 1})
	for i, f := range plan.Faults {
		s.queue.push(event{at: f.From, kind: evFaultStart, fault: i})
		s.queue.push(event{at: f.Until, kind: evFaultEnd, fault: i})
	}
	var peers []raft.NodeID
	for i := range plan.Nodes {
		peers = append(peers, raft.NodeID(i+1))
	}
	for _, id := range peers {
		h := newHost(s, id, peers)
		s.hosts = append(s.hosts, h)
		h.start()
	}
	for i := range plan.Clients {
		c := newSimClient(seed, uint64(i+1), plan)
		s.clients = append(s.clients, c)
		s.scheduleNext(c)
	}
	return s
}

// dice returns the random source of a node's component.
func (s *simulation) dice(format string, id raft.NodeID) *dice {
	return newDice(s.seed, fmt.Sprintf(format, id), &s.now)
}

// report notes the first violation. The run stops after the current event.
func (s *simulation) report(err error) {
	if s.violation == nil {
		s.violation = err
	}
}

// buggify decides when a node takes a rare path. Each site on each node is
// either off for the whole run or active a few percent of the time.
func (s *simulation) buggify(id raft.NodeID) env.Buggify {
	if !s.plan.Buggify {
		return nil
	}
	type site struct {
		dice    *dice
		percent int
	}
	sites := map[string]*site{}
	return func(name string) bool {
		if sites[name] == nil {
			percent := pick(stream(s.seed, fmt.Sprintf("buggify/%d/%s/rate", id, name)), 0, 0, 2, 5, 10)
			sites[name] = &site{dice: s.dice("buggify/%d/"+name, id), percent: percent}
		}
		fires := sites[name].dice.IntN(100) < sites[name].percent
		return fires && s.now < s.plan.CalmAt
	}
}

func (s *simulation) handle(e event) {
	switch e.kind {
	case evFaultStart, evFaultEnd:
		s.handleFault(e)
	case evCrash:
		if h := s.hosts[e.node-1]; h.driver != nil && e.boot == h.boot {
			h.crashBriefly()
		}
	case evRestart:
		s.hosts[e.node-1].restart()
	case evTick, evSyncDone, evMessage, evRequest:
		s.handleNode(e)
	case evReply, evClientNext, evClientRetry, evClientTimeout:
		s.handleClient(e)
	}
}

func (s *simulation) handleFault(e event) {
	f := s.plan.Faults[e.fault]
	starts := e.kind == evFaultStart
	s.net.setFault(e.fault, starts)
	s.trace.fault(e, f)
	if f.Kind != Crash {
		return
	}
	if !starts {
		if h := s.crashed[e.fault]; h != nil {
			h.restart()
		}
		return
	}
	target := s.leader()
	if f.Node != raft.None {
		target = s.hosts[f.Node-1]
	}
	if target != nil && target.driver != nil {
		target.crash()
		s.crashed[e.fault] = target
	}
}

// leader returns the running leader of the highest term, or nil.
func (s *simulation) leader() *host {
	var best *host
	for _, h := range s.hosts {
		if st := h.status(); st.Role == raft.Leader && (best == nil || st.Term > best.status().Term) {
			best = h
		}
	}
	return best
}

// handleNode gives an event to a node, then checks the result.
func (s *simulation) handleNode(e event) {
	h := s.hosts[e.node-1]
	if (e.kind == evTick || e.kind == evSyncDone) && e.boot != h.boot {
		return // meant for the node before it crashed
	}
	if h.driver == nil {
		s.trace.lost(e, "node down")
		return
	}
	if e.kind == evMessage && s.net.partitioned(e.message.From, e.message.To) {
		s.trace.lost(e, "partition")
		return
	}
	before := h.status()
	s.trace.nodeInput(e)
	switch e.kind {
	case evTick:
		s.queue.push(event{at: e.at + tickInterval, kind: evTick, node: e.node, boot: e.boot})
		h.driver.Handle(driver.Input{Tick: true})
	case evSyncDone:
		h.disk.syncDone()
		h.driver.SyncDone()
	case evMessage:
		h.driver.Handle(driver.Input{Message: &e.message})
	case evRequest:
		h.driver.Handle(driver.Input{Request: &e.request})
	}
	after := h.status()
	s.trace.nodeOutcome(e, before, after)
	h.check()
	if life := s.net.churning(); life > 0 && before.Role != raft.Leader && after.Role == raft.Leader {
		end := s.now + between(h.accidents.roll(), 0, life)
		s.queue.push(event{at: end, kind: evCrash, node: h.id, boot: h.boot})
	}
	s.updateAgreement()
}

func (s *simulation) sendMessage(m raft.Message) {
	s.report(s.election.OnSend(m))
	delays := s.net.transmit(nodeAddress(m.From), nodeAddress(m.To))
	for _, delay := range delays {
		s.queue.push(event{at: s.now + delay, kind: evMessage, node: m.To, message: m})
	}
	if len(delays) == 0 {
		s.trace.lost(event{at: s.now, kind: evMessage, node: m.To, message: m}, "dropped")
	}
}

// updateAgreement notes when the nodes start or stop agreeing on a leader.
func (s *simulation) updateAgreement() {
	first := s.hosts[0].status()
	leader := first.Leader
	for _, h := range s.hosts[1:] {
		if st := h.status(); st.Term != first.Term || st.Leader != leader {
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
		return &check.Violation{Check: StableLeader, Detail: fmt.Sprintf(
			"no agreed leader at the end, %v after faults stopped", s.plan.End-s.plan.CalmAt)}
	}
	if s.agreedSince > s.plan.CalmAt+settleWithin {
		return &check.Violation{Check: StableLeader, Detail: fmt.Sprintf(
			"n%d was agreed on only at %v, faults stopped at %v", s.agreed, s.agreedSince, s.plan.CalmAt)}
	}
	return nil
}

func (s *simulation) highestCommit() uint64 {
	var highest uint64
	for _, h := range s.hosts {
		highest = max(highest, h.status().Commit)
	}
	return highest
}

func (s *simulation) checkCatchUp() error {
	for _, h := range s.hosts {
		if commit := h.status().Commit; commit < s.settledCommit {
			return &check.Violation{Check: CatchUp, Detail: fmt.Sprintf(
				"n%d knows only %d committed entries at the end, others had %d at %v",
				h.id, commit, s.settledCommit, s.plan.CalmAt+settleWithin)}
		}
	}
	return nil
}
