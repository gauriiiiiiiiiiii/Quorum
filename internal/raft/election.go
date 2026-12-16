package raft

// becomeFollower enters follower state in the given term, which is never
// lower than the current one.
func (n *Node) becomeFollower(term uint64, leader NodeID) {
	// A vote belongs to a term. Clearing it while the term stays the same
	// would let this node vote twice, and two leaders could be elected.
	if term > n.term || n.cfg.Bugs.ResetVoteSameTerm {
		n.votedFor = None
	}
	n.term = term
	n.role = Follower
	n.leader = leader
}

// campaign starts an election for a new term (5.2).
func (n *Node) campaign() {
	n.term++
	n.role = Candidate
	n.leader = None
	n.votedFor = n.cfg.ID
	n.votes = map[NodeID]bool{n.cfg.ID: true}
	n.resetElectionTimer()
	for _, peer := range n.cfg.Peers {
		if peer != n.cfg.ID {
			n.send(Message{Type: RequestVote, To: peer, LastLogIndex: n.lastIndex, LastLogTerm: n.lastTerm})
		}
	}
	n.maybeWin()
}

// maybeWin makes a candidate the leader once a majority has voted for it. Any
// two majorities share a node and a node votes once per term, so at most one
// candidate per term gets here.
func (n *Node) maybeWin() {
	if len(n.votes) <= len(n.cfg.Peers)/2 {
		return
	}
	n.role = Leader
	n.leader = n.cfg.ID
	// A leader's election timer does not run. Reset it now so that it starts
	// fresh whenever this node steps down.
	n.resetElectionTimer()
	n.broadcastHeartbeat()
}

// handleRequestVote answers a RequestVote from the current term (5.2, 5.4.1).
func (n *Node) handleRequestVote(m Message) {
	free := n.votedFor == None || n.votedFor == m.From
	granted := free && n.upToDate(m.LastLogIndex, m.LastLogTerm)
	if granted {
		n.votedFor = m.From
		n.resetElectionTimer()
	}
	n.send(Message{Type: RequestVoteReply, To: m.From, Granted: granted})
}

// upToDate reports whether a log ending at (index, term) is at least as up to
// date as ours: the later last term wins, then the longer log (5.4.1).
func (n *Node) upToDate(index, term uint64) bool {
	if term != n.lastTerm {
		return term > n.lastTerm
	}
	return index >= n.lastIndex
}

func (n *Node) handleVoteReply(m Message) {
	if n.role != Candidate || !m.Granted {
		return
	}
	n.votes[m.From] = true
	n.maybeWin()
}

// handleAppendEntries accepts the sender as leader of the current term. A candidate
// that sees one has lost the election (5.2).
func (n *Node) handleAppendEntries(m Message) {
	n.becomeFollower(m.Term, m.From)
	n.resetElectionTimer()
	n.send(Message{Type: AppendEntriesReply, To: m.From, Success: true})
}

func (n *Node) broadcastHeartbeat() {
	n.heartbeatElapsed = 0
	for _, peer := range n.cfg.Peers {
		if peer != n.cfg.ID {
			n.send(Message{Type: AppendEntries, To: peer})
		}
	}
}

// resetElectionTimer restarts the timer with a new random timeout. The spread
// makes it likely that one node stands well before the others (5.2).
func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	n.electionTimeout = n.cfg.ElectionTicks + n.cfg.Rand.IntN(n.cfg.ElectionTicks)
}
