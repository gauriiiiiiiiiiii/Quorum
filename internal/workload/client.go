// Package workload simulates clients. A Client decides what to send and how to
// react to answers. It knows nothing about time; the simulator tells it when
// to act.
package workload

import (
	"github.com/gauriiiiiiiiiiii/quorum/internal/driver"
	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

type Outcome uint8

const (
	Ignore Outcome = iota // nothing to do: an old or duplicate answer
	Retry                 // send again, after a short pause
	Done                  // the operation is complete
)

// Client runs one operation at a time and retries it until it is answered.
type Client struct {
	id     uint64
	nodes  int
	target raft.NodeID

	seq     uint64 // of the latest write
	command kv.Command
	busy    bool

	attempts uint64 // sent so far, over all operations
	first    uint64 // first attempt of the current operation

	seen map[string]*string // last known value per key, nil if absent
}

func NewClient(id uint64, nodes int, target raft.NodeID) *Client {
	return &Client{id: id, nodes: nodes, target: target, seen: map[string]*string{}}
}

// requestID is unique over all clients and attempts.
func (c *Client) requestID(attempt uint64) uint64 { return c.id<<32 | attempt }

// ClientOf returns the client that chose a request ID.
func ClientOf(requestID uint64) uint64 { return requestID >> 32 }

// Begin starts an operation. The client fills in its identity, and for a CAS
// the value it last saw, so that a fair share of swaps succeed.
func (c *Client) Begin(cmd kv.Command) {
	cmd.Client = c.id
	if cmd.Op != kv.Get {
		c.seq++
		cmd.Seq = c.seq
	}
	if cmd.Op == kv.CAS {
		cmd.Expect = c.seen[cmd.Key]
	}
	c.command = cmd
	c.busy = true
	c.first = c.attempts + 1
}

// Command returns the current or latest operation.
func (c *Client) Command() kv.Command { return c.command }

// Send returns the next attempt and the node it goes to. The command, with its
// sequence number, is the same in every attempt.
func (c *Client) Send() (raft.NodeID, driver.Request) {
	c.attempts++
	return c.target, driver.Request{ID: c.requestID(c.attempts), Command: c.command}
}

// Current reports whether the ID belongs to the attempt we are waiting for.
func (c *Client) Current(requestID uint64) bool {
	return c.busy && requestID == c.requestID(c.attempts)
}

// TimedOut reports whether to send again because an attempt got no answer.
func (c *Client) TimedOut(requestID uint64) bool {
	if !c.Current(requestID) {
		return false
	}
	c.tryNextNode()
	return true
}

func (c *Client) tryNextNode() { c.target = c.target%raft.NodeID(c.nodes) + 1 }

// Receive handles an answer. Success counts whichever attempt it belongs to: a
// retried write returns the saved result of the first one that was applied.
func (c *Client) Receive(r driver.Reply) Outcome {
	switch {
	case !c.busy || r.ID < c.requestID(c.first):
		return Ignore
	case r.Status == driver.OK:
		c.busy = false
		c.remember(r.Result)
		return Done
	case !c.Current(r.ID):
		return Ignore
	}
	if r.Leader != raft.None && r.Leader != c.target {
		c.target = r.Leader
	} else {
		c.tryNextNode()
	}
	return Retry
}

func (c *Client) remember(res kv.Result) {
	cmd := c.command
	switch {
	case cmd.Op == kv.Delete:
		c.seen[cmd.Key] = nil
	case cmd.Op == kv.Put || cmd.Op == kv.CAS && res.OK:
		c.seen[cmd.Key] = &cmd.Value
	case res.Found:
		c.seen[cmd.Key] = &res.Value
	default:
		c.seen[cmd.Key] = nil
	}
}
