package raft

// becomeFollower enters follower state in the given term, which is never
// lower than the current one.
func (n *Node) becomeFollower(term uint64, leader NodeID) {
	// A vote belongs to a term. Clearing it while the term stays the same
	// would let this node vote twice, and two leaders could be elected.
	if term > n.term || n.cfg.Bugs.ResetVoteSameTerm {
		n.votedFor = None
	}
	if term > n.term {
		n.incoming = Snapshot{} // another leader may encode its store differently
	}
	if n.role == Leader {
		n.resetElectionTimer() // do not stand again at once
	}
	n.term = term
	n.role = Follower
	n.leader = leader
	n.reads = nil
}

// campaign starts an election for a new term (5.2).
func (n *Node) campaign() {
	n.term++
	n.incoming = Snapshot{}
	n.role = Candidate
	n.leader = None
	n.votedFor = n.cfg.ID
	n.votes = map[NodeID]bool{n.cfg.ID: true}
	n.resetElectionTimer()
	for _, peer := range n.cfg.Peers {
		if peer != n.cfg.ID {
			n.send(Message{
				Type: RequestVote, To: peer,
				LastLogIndex: n.log.lastIndex(), LastLogTerm: n.log.lastTerm(),
			})
		}
	}
	n.maybeWin()
}

// maybeWin makes a candidate the leader once a majority has voted for it. Any
// two majorities share a node and a node votes once per term, so at most one
// candidate per term gets here.
func (n *Node) maybeWin() {
	if len(n.votes) >= n.majority() {
		n.becomeLeader()
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.leader = n.cfg.ID
	n.electionElapsed = 0 // from here on it times heardFromMajority
	n.readRound = 0
	n.reads = nil
	n.progress = map[NodeID]*progress{}
	for _, peer := range n.cfg.Peers {
		n.progress[peer] = &progress{next: n.log.lastIndex() + 1, probing: true}
	}
	// Entries from earlier terms can only be committed together with one from
	// this term (5.4.2). Write one now rather than wait for a client.
	n.appendAsLeader(nil)
	n.broadcast()
	n.maybeCommit()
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
// date as ours: the later last term wins, then the longer log (5.4.1). This
// keeps a node that misses committed entries from becoming leader.
func (n *Node) upToDate(index, term uint64) bool {
	if term != n.log.lastTerm() {
		return term > n.log.lastTerm()
	}
	return index >= n.log.lastIndex()
}

func (n *Node) handleVoteReply(m Message) {
	if n.role != Candidate || !m.Granted {
		return
	}
	n.votes[m.From] = true
	n.maybeWin()
}

// resetElectionTimer restarts the timer with a new random timeout. The spread
// makes it likely that one node stands well before the others (5.2).
func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	n.electionTimeout = n.cfg.ElectionTicks + n.cfg.Rand.IntN(n.cfg.ElectionTicks)
	if n.cfg.Buggify.At("short-election-timeout") {
		n.electionTimeout = n.cfg.HeartbeatTicks
	}
}
