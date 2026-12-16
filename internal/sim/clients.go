package sim

import (
	"fmt"

	"github.com/gauriiiiiiiiiiii/quorum/internal/check"
	"github.com/gauriiiiiiiiiiii/quorum/internal/driver"
	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
	"github.com/gauriiiiiiiiiiii/quorum/internal/workload"
)

const (
	clientTimeout = 500 * Millisecond
	clientBackoff = 30 * Millisecond // pause after a refusal
)

// simClient runs a client's part of the plan and records what it observes.
type simClient struct {
	*workload.Client
	id      uint64
	ops     []ClientOp
	history []check.Operation
}

func newSimClient(seed uint64, id uint64, plan Plan) *simClient {
	first := raft.NodeID(1 + stream(seed, fmt.Sprintf("client/%d", id)).IntN(plan.Nodes))
	return &simClient{Client: workload.NewClient(id, plan.Nodes, first), id: id, ops: plan.Clients[id-1]}
}

// scheduleNext lets the client start its next operation when it is due.
func (s *simulation) scheduleNext(c *simClient) {
	if done := len(c.history); done < len(c.ops) {
		s.queue.push(event{at: max(s.now, c.ops[done].At), kind: evClientNext, client: c.id})
	}
}

func (s *simulation) handleClient(e event) {
	c := s.clients[e.client-1]
	switch e.kind {
	case evClientNext:
		c.Begin(c.ops[len(c.history)].Command)
		c.history = append(c.history, check.Operation{Client: c.id, Command: c.Command(), Call: int64(s.now)})
		s.sendRequest(c)
	case evClientRetry:
		if c.Current(e.attempt) {
			s.sendRequest(c)
		}
	case evClientTimeout:
		if c.TimedOut(e.attempt) {
			s.sendRequest(c)
		}
	case evReply:
		outcome := c.Receive(e.reply)
		s.trace.reply(e, outcome)
		switch outcome {
		case workload.Retry:
			s.queue.push(event{at: s.now + clientBackoff, kind: evClientRetry, client: c.id, attempt: e.reply.ID})
		case workload.Done:
			op := &c.history[len(c.history)-1]
			op.Done, op.Return, op.Result = true, int64(s.now), e.reply.Result
			s.scheduleNext(c)
		}
	}
}

func (s *simulation) sendRequest(c *simClient) {
	node, req := c.Send()
	for _, delay := range s.net.transmit(clientAddress(c.id), nodeAddress(node)) {
		s.queue.push(event{at: s.now + delay, kind: evRequest, node: node, request: req})
	}
	s.queue.push(event{at: s.now + clientTimeout, kind: evClientTimeout, client: c.id, attempt: req.ID})
}

func (s *simulation) sendReply(from raft.NodeID, r driver.Reply) {
	client := workload.ClientOf(r.ID)
	for _, delay := range s.net.transmit(nodeAddress(from), clientAddress(client)) {
		s.queue.push(event{at: s.now + delay, kind: evReply, client: client, from: from, reply: r})
	}
}

// checkClients judges the finished run from the clients' point of view.
func (s *simulation) checkClients() error {
	var history []check.Operation
	for _, c := range s.clients {
		for _, op := range c.history {
			// Once faults have stopped, nobody may wait for long.
			deadline := max(Time(op.Call), s.plan.CalmAt) + settleWithin
			if op.Done && Time(op.Return) > deadline || !op.Done && deadline <= s.plan.End {
				return &check.Violation{Check: ClientProgress, Detail: fmt.Sprintf(
					"c%d started %q at %v and had no answer by %v", c.id, op.Command, Time(op.Call), deadline)}
			}
			history = append(history, op)
		}
	}
	return check.Linearizable(history)
}

func (s *simulation) completedOps() int {
	done := 0
	for _, c := range s.clients {
		for _, op := range c.history {
			if op.Done {
				done++
			}
		}
	}
	return done
}

func describeRequest(r driver.Request) string {
	cmd := r.Command
	if cmd.Op == kv.Get {
		return fmt.Sprintf("request from c%d: %v", cmd.Client, cmd)
	}
	return fmt.Sprintf("request from c%d: %v (seq %d)", cmd.Client, cmd, cmd.Seq)
}
