// Package raft implements the Raft consensus algorithm as a pure state
// machine, written from "In Search of an Understandable Consensus Algorithm"
// (Ongaro and Ousterhout). Section and figure numbers in comments refer to it.
//
// A Node does no I/O, starts no goroutines and reads no clock. Each input
// (Tick, Step, Propose, ReadIndex) returns a Ready saying what the caller must
// do.
package raft

const (
	defaultMaxEntries = 1024
	// A chunk should take less time than an election timeout, also on a slow
	// network, because it holds up the heartbeats behind it.
	defaultSnapshotChunk = 256 << 10
)

// Node is one Raft server. It is not safe for concurrent use.
type Node struct {
	cfg Config

	// Persistent state (Figure 2). The caller learns of changes via Ready.
	term     uint64
	votedFor NodeID
	log      raftLog
	snapshot Snapshot

	// Volatile state.
	role   Role
	leader NodeID
	commit uint64 // highest index known to be committed
	handed uint64 // highest index handed out in Ready.Committed

	// incoming is the part of a snapshot received from the leader of this term.
	incoming Snapshot

	// Election state.
	votes           map[NodeID]bool // who granted us a vote in this election
	electionElapsed int             // ticks since the timer was last reset
	electionTimeout int             // ticks at which we stand for election

	// Leader state, rebuilt at each election.
	progress         map[NodeID]*progress
	heartbeatElapsed int
	readRound        uint64 // number of the latest round, see reads.go
	reads            []pendingRead

	// Output gathered during the current input.
	reported HardState // last hard state handed to the caller
	out      Ready
}

// New returns a follower that starts from the given durable state.
func New(cfg Config, st State) *Node {
	if cfg.MaxEntries == 0 {
		cfg.MaxEntries = defaultMaxEntries
	}
	if cfg.SnapshotChunk == 0 {
		cfg.SnapshotChunk = defaultSnapshotChunk
	}
	n := &Node{
		cfg:      cfg,
		term:     st.HardState.Term,
		votedFor: st.HardState.VotedFor,
		log:      raftLog{base: st.LogBase, baseTerm: st.LogBaseTerm, entries: st.Entries},
		snapshot: st.Snapshot,
		commit:   st.Snapshot.Index, // a snapshot holds only committed entries
		handed:   st.Snapshot.Index,
		reported: st.HardState,
	}
	n.resetElectionTimer()
	return n
}

// Tick advances logical time by one unit.
func (n *Node) Tick() Ready {
	n.electionElapsed++
	switch {
	case n.role == Leader:
		n.tickLeader()
	case n.electionElapsed >= n.electionTimeout:
		n.campaign()
	}
	return n.ready()
}

func (n *Node) tickLeader() {
	if n.electionElapsed >= n.cfg.ElectionTicks {
		n.electionElapsed = 0
		if !n.heardFromMajority() {
			n.becomeFollower(n.term, None)
			return
		}
	}
	n.heartbeatElapsed++
	if n.heartbeatElapsed >= n.cfg.HeartbeatTicks {
		n.resendChunks()
		n.broadcast()
	}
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
		n.handleAppendReply(m)
	case InstallSnapshot:
		n.handleInstallSnapshot(m)
	case InstallSnapshotReply:
		n.handleSnapshotReply(m)
	}
	return n.ready()
}

// Propose adds client commands to the log. It returns the index of the first,
// or 0 if this node is not the leader; the others follow directly. A command
// counts only once an entry with its index and the current term comes out of
// Ready.Committed, because another leader may still replace it.
func (n *Node) Propose(commands ...[]byte) (first uint64, rd Ready) {
	if n.role != Leader {
		return 0, n.ready()
	}
	first = n.log.lastIndex() + 1
	for _, data := range commands {
		n.appendAsLeader(data)
	}
	for _, peer := range n.cfg.Peers {
		// A probing peer gets the entry once we know where its log matches.
		if peer != n.cfg.ID && !n.progress[peer].probing {
			n.sendAppend(peer)
		}
	}
	n.maybeCommit()
	return first, n.ready()
}

// Compact records that the state machine, as of index, is saved in data.
// Entries up to index are dropped from the log, except the last keep of them,
// which spare slightly slow followers a full snapshot. index must be applied.
func (n *Node) Compact(index uint64, data []byte, keep uint64) {
	term, _ := n.log.term(index)
	n.snapshot = Snapshot{Index: index, Term: term, Data: data}
	if index > keep {
		n.log.compactTo(index - keep)
	}
}

// State returns everything that belongs on disk, for writing a fresh log file.
func (n *Node) State() State {
	return State{
		HardState:   HardState{Term: n.term, VotedFor: n.votedFor},
		Snapshot:    n.snapshot,
		LogBase:     n.log.base,
		LogBaseTerm: n.log.baseTerm,
		Entries:     n.log.entries,
	}
}

// Status returns a summary of the node's state.
func (n *Node) Status() Status {
	return Status{
		ID: n.cfg.ID, Role: n.role, Term: n.term, VotedFor: n.votedFor, Leader: n.leader,
		LastIndex: n.log.lastIndex(), Commit: n.commit,
	}
}

// refuseStale answers a request from an old term so that its sender learns
// the current term and steps down (5.1). Old replies are dropped.
func (n *Node) refuseStale(m Message) {
	switch m.Type {
	case RequestVote:
		n.send(Message{Type: RequestVoteReply, To: m.From})
	case AppendEntries, InstallSnapshot:
		n.send(Message{Type: AppendEntriesReply, To: m.From})
	}
}

func (n *Node) send(m Message) {
	m.From = n.cfg.ID
	m.Term = n.term
	n.out.Messages = append(n.out.Messages, m)
}

func (n *Node) majority() int { return len(n.cfg.Peers)/2 + 1 }

// ready hands over the output of the current input and clears it.
func (n *Node) ready() Ready {
	rd := n.out
	n.out = Ready{}
	if hs := (HardState{Term: n.term, VotedFor: n.votedFor}); hs != n.reported {
		n.reported = hs
		rd.HardState = &hs
	}
	limit := n.commit
	if n.cfg.Bugs.ApplyUncommitted {
		limit = n.log.lastIndex()
	}
	if limit > n.handed {
		rd.Committed = n.log.span(n.handed+1, limit)
		n.handed = limit
	}
	return rd
}
