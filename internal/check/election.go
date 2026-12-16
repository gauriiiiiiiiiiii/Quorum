// Package check holds the correctness checks the simulator runs after every
// step. A check sees only what a node sends and reports, never its internals.
package check

import (
	"fmt"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

// Names of the checks in this file. A violation's message starts with one.
const (
	OneLeaderPerTerm   = "one-leader-per-term"
	OneVotePerTerm     = "one-vote-per-term"
	TermNeverDecreases = "term-never-decreases"
)

type ballot struct {
	voter raft.NodeID
	term  uint64
}

// Election checks Election Safety (Figure 3) and the rule it rests on: a node
// votes at most once per term.
type Election struct {
	leaders map[uint64]raft.NodeID // term -> leader
	votes   map[ballot]raft.NodeID // -> candidate
	terms   map[raft.NodeID]uint64 // last term seen
}

func NewElection() *Election {
	return &Election{
		leaders: map[uint64]raft.NodeID{},
		votes:   map[ballot]raft.NodeID{},
		terms:   map[raft.NodeID]uint64{},
	}
}

// OnSend checks one outgoing message. Votes are judged by what a node sends,
// not by its votedFor field: a vote that a crash wipes out before it was sent
// never counted, and the node may legally vote again.
func (c *Election) OnSend(m raft.Message) error {
	switch {
	case m.Type == raft.RequestVote:
		return c.vote(m.From, m.Term, m.From) // a candidate votes for itself
	case m.Type == raft.RequestVoteReply && m.Granted:
		return c.vote(m.From, m.Term, m.To)
	}
	return nil
}

func (c *Election) vote(voter raft.NodeID, term uint64, candidate raft.NodeID) error {
	key := ballot{voter, term}
	if prev, ok := c.votes[key]; ok && prev != candidate {
		return fmt.Errorf("%s: n%d voted for both n%d and n%d in term %d",
			OneVotePerTerm, voter, prev, candidate, term)
	}
	c.votes[key] = candidate
	return nil
}

// OnStatus checks a node's state after it handled an event.
func (c *Election) OnStatus(s raft.Status) error {
	if prev := c.terms[s.ID]; s.Term < prev {
		return fmt.Errorf("%s: n%d went from term %d to %d", TermNeverDecreases, s.ID, prev, s.Term)
	}
	c.terms[s.ID] = s.Term
	if s.Role != raft.Leader {
		return nil
	}
	if prev, ok := c.leaders[s.Term]; ok && prev != s.ID {
		return fmt.Errorf("%s: n%d and n%d both lead term %d", OneLeaderPerTerm, prev, s.ID, s.Term)
	}
	c.leaders[s.Term] = s.ID
	return nil
}
