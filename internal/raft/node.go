// Package raft implements the Raft consensus algorithm as a pure state
// machine, written from "In Search of an Understandable Consensus Algorithm"
// (Ongaro and Ousterhout). Section and figure numbers in comments refer to it.
//
// A Node does no I/O, starts no goroutines and reads no clock. Each input
// (Tick, Step, Propose) returns a Ready saying what the caller must do.
package raft

// Node is one Raft server. It is not safe for concurrent use.
type Node struct {
	cfg Config

	// Persistent state (Figure 2). The caller learns of changes via Ready.
	term     uint64
	votedFor NodeID

	// Position of the last log entry. Always zero until replication exists.
	lastIndex uint64
	lastTerm  uint64

	// Volatile state.
	role   Role
	leader NodeID
	votes  map[NodeID]bool // who granted us a vote in this election

	electionElapsed  int // ticks since the election timer was last reset
	electionTimeout  int // ticks at which we stand for election
	heartbeatElapsed int // leader only

	// Output gathered during the current input.
	reported HardState // last hard state handed to the caller
	msgs     []Message
}

// New returns a follower that starts from the given durable state.
func New(cfg Config, restored Restored) *Node {
	n := &Node{
		cfg:      cfg,
		term:     restored.HardState.Term,
		votedFor: restored.HardState.VotedFor,
		reported: restored.HardState,
	}
	n.resetElectionTimer()
	return n
}

// Tick advances logical time by one unit.
func (n *Node) Tick() Ready {
	if n.role == Leader {
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.cfg.HeartbeatTicks {
			n.broadcastHeartbeat()
		}
		return n.ready()
	}
	n.electionElapsed++
	if n.electionElapsed >= n.electionTimeout {
		n.campaign()
	}
	return n.ready()
}

// Step handles one message from a peer.
func (n *Node) Step(m Message) Ready {
	// Any RPC with a higher term makes us a follower of that term (5.1).
	if m.Term > n.term {
		n.becomeFollower(m.Term, None)
	}
	if m.Term < n.term {
		n.refuseStale(m)
		return n.ready()
	}
	switch m.Type {
	case RequestVote:
		n.handleRequestVote(m)
	case RequestVoteReply:
		n.handleVoteReply(m)
	case AppendEntries:
		n.handleAppendEntries(m)
	case AppendEntriesReply:
		// Only its term matters until there is a log to replicate.
	}
	return n.ready()
}

// Propose submits a client command. It does nothing until milestone 2.
func (n *Node) Propose(data []byte) Ready {
	return n.ready()
}

// Status returns a snapshot of the node's state.
func (n *Node) Status() Status {
	return Status{ID: n.cfg.ID, Role: n.role, Term: n.term, VotedFor: n.votedFor, Leader: n.leader}
}

// refuseStale answers a request from an old term so that its sender learns
// the current term and steps down (5.1). Old replies are dropped.
func (n *Node) refuseStale(m Message) {
	switch m.Type {
	case RequestVote:
		n.send(Message{Type: RequestVoteReply, To: m.From})
	case AppendEntries:
		n.send(Message{Type: AppendEntriesReply, To: m.From})
	}
}

func (n *Node) send(m Message) {
	m.From = n.cfg.ID
	m.Term = n.term
	n.msgs = append(n.msgs, m)
}

// ready hands over the output of the current input and clears it.
func (n *Node) ready() Ready {
	rd := Ready{Messages: n.msgs}
	n.msgs = nil
	if hs := (HardState{Term: n.term, VotedFor: n.votedFor}); hs != n.reported {
		n.reported = hs
		rd.HardState = &hs
	}
	return rd
}
