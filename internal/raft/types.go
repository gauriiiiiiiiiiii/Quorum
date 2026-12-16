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

// MsgType names the RPCs of the paper's Figures 2 and 13. Requests and
// replies are separate one-way messages, because the network can lose either.
type MsgType uint8

const (
	RequestVote MsgType = iota + 1
	RequestVoteReply
	AppendEntries // with no entries it is a heartbeat
	AppendEntriesReply
	InstallSnapshot
	InstallSnapshotReply // asks for more; AppendEntriesReply says that all of it is stored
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
	case InstallSnapshot:
		return "InstallSnapshot"
	case InstallSnapshotReply:
		return "InstallSnapshotReply"
	}
	return fmt.Sprintf("MsgType(%d)", uint8(t))
}

// Entry is one slot of the replicated log. Empty Data marks the no-op a new
// leader writes.
type Entry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// Snapshot replaces all log entries up to and including Index.
type Snapshot struct {
	Index uint64
	Term  uint64 // term of the entry at Index
	Data  []byte // state machine contents
}

// Message is one Raft message. It is flat: each type uses only some fields.
type Message struct {
	Type MsgType
	From NodeID
	To   NodeID
	Term uint64 // sender's current term

	// RequestVote: the candidate's last log position.
	LastLogIndex uint64
	LastLogTerm  uint64
	// RequestVoteReply.
	Granted bool

	// AppendEntries. The reply echoes PrevLogIndex and ReadRound.
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
	ReadRound    uint64 // see Node.ReadIndex

	// AppendEntriesReply.
	Success       bool
	MatchIndex    uint64 // on success: the follower's log matches up to here
	ConflictIndex uint64 // on failure: where the leader should resume

	// InstallSnapshot carries one chunk, as in Figure 13: Snapshot.Data holds
	// only the bytes from Offset on, and Done marks the last chunk. In the reply,
	// Offset is how much of snapshot SnapshotIndex the follower has.
	Snapshot      *Snapshot
	Offset        uint64
	Done          bool
	SnapshotIndex uint64
}

// HardState is the state Figure 2 requires on stable storage, log aside.
type HardState struct {
	Term     uint64
	VotedFor NodeID
}

// State is everything a node keeps on disk. Zero for a brand-new node.
type State struct {
	HardState HardState
	Snapshot  Snapshot // zero Index means none

	// The log holds the entries after LogBase. LogBase can be lower than
	// Snapshot.Index, because some older entries are kept for slow followers.
	LogBase     uint64
	LogBaseTerm uint64
	Entries     []Entry
}

// ReadState says that a read is safe once the state machine has applied Index.
type ReadState struct {
	ID    uint64 // as passed to ReadIndex
	Index uint64
}

// Ready is everything the caller must do after an input, in this order:
// save, sync, send, install, apply.
type Ready struct {
	// HardState, Entries and Snapshot must be durable before any message is
	// sent or entry applied. HardState and Snapshot are nil if unchanged. An
	// entry whose index is already in the log replaces it and all later ones.
	HardState *HardState
	Entries   []Entry
	Snapshot  *Snapshot // also to be loaded into the state machine

	Messages   []Message
	Committed  []Entry // to apply, in order
	ReadStates []ReadState
}

// Merge adds the output of a later input, so that several inputs can share one
// disk sync.
func (r *Ready) Merge(next Ready) {
	if next.HardState != nil {
		r.HardState = next.HardState
	}
	if next.Snapshot != nil {
		r.Snapshot = next.Snapshot
	}
	r.Entries = append(r.Entries, next.Entries...)
	r.Messages = append(r.Messages, next.Messages...)
	r.Committed = append(r.Committed, next.Committed...)
	r.ReadStates = append(r.ReadStates, next.ReadStates...)
}

// Status is a read-only view for checkers, traces and operators.
type Status struct {
	ID        NodeID
	Role      Role
	Term      uint64
	VotedFor  NodeID
	Leader    NodeID // last known leader of Term, or None
	LastIndex uint64
	Commit    uint64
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

	// MaxEntries caps the entries in one AppendEntries. 0 means 1024.
	MaxEntries int
	// SnapshotChunk is the number of bytes of a snapshot sent at once. 0 means
	// 256 KiB.
	SnapshotChunk int

	Rand    env.Rand
	Buggify env.Buggify // nil outside the simulator
	Bugs    bugs.Flags
}
