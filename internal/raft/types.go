package raft

import (
	"fmt"

	"github.com/gauriiiiiiiiiiii/quorum/internal/bugs"
	"github.com/gauriiiiiiiiiiii/quorum/internal/env"
)

// NodeID identifies a cluster member. Real members are numbered from 1.
type NodeID uint64

// None means "no node": no vote cast, or no known leader.
const None NodeID = 0

// Role is what a node currently believes it is.
type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return fmt.Sprintf("Role(%d)", uint8(r))
}

// MsgType names the RPCs of the paper's Figure 2. Requests and replies are
// separate one-way messages, because the network can lose either one.
type MsgType uint8

const (
	RequestVote        MsgType = iota + 1 // RequestVote
	RequestVoteReply                      // RequestVote reply
	AppendEntries                         // AppendEntries; empty ones are heartbeats
	AppendEntriesReply                    // AppendEntries reply
)

func (t MsgType) String() string {
	switch t {
	case RequestVote:
		return "RequestVote"
	case RequestVoteReply:
		return "RequestVoteReply"
	case AppendEntries:
		return "AppendEntries"
	case AppendEntriesReply:
		return "AppendEntriesReply"
	}
	return fmt.Sprintf("MsgType(%d)", uint8(t))
}

// Message is one Raft message. It is flat: each type uses only some fields.
type Message struct {
	Type MsgType
	From NodeID
	To   NodeID
	Term uint64 // sender's current term

	LastLogIndex uint64 // RequestVote: candidate's last log position
	LastLogTerm  uint64

	Granted bool // RequestVoteReply
	Success bool // AppendEntriesReply
}

// HardState is the state Figure 2 requires on stable storage, log aside.
type HardState struct {
	Term     uint64
	VotedFor NodeID
}

// Ready is everything the caller must do after one input.
type Ready struct {
	// HardState is non-nil if it changed. It must be durable before any of
	// Messages is sent.
	HardState *HardState
	Messages  []Message
}

// Status is a read-only view for checkers and traces.
type Status struct {
	ID       NodeID
	Role     Role
	Term     uint64
	VotedFor NodeID
	Leader   NodeID // last known leader of Term, or None
}

// Config is fixed for the lifetime of a Node.
type Config struct {
	ID    NodeID
	Peers []NodeID // all members, including ID, in ascending order

	// ElectionTicks is the shortest election timeout. Each timeout is drawn
	// uniformly from [ElectionTicks, 2*ElectionTicks).
	ElectionTicks int
	// HeartbeatTicks must be well below ElectionTicks.
	HeartbeatTicks int

	Rand env.Rand
	Bugs bugs.Flags
}

// Restored is the durable state a node starts from. Zero for a new node.
type Restored struct {
	HardState HardState
}
