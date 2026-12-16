package raft

// pendingRead is a read waiting for proof that we are still the leader.
type pendingRead struct {
	id    uint64
	index uint64 // commit index when the read started
	round uint64 // 0 until it starts
}

// ReadIndex asks for linearizable reads without writing to the log (section 8;
// Ongaro's thesis, 6.4). It returns false if this node is not the leader.
//
// A leader that was replaced without noticing would return old data. So the
// leader notes its commit index, starts a numbered round of heartbeats, and
// answers once a majority has replied to that round or a later one. At that
// moment no newer leader can have committed anything before the read began.
//
// The ids come back in Ready.ReadStates. Reads asked for together share a round.
func (n *Node) ReadIndex(ids ...uint64) (bool, Ready) {
	if n.role != Leader {
		return false, n.ready()
	}
	for _, id := range ids {
		if n.cfg.Bugs.LocalReads {
			n.out.ReadStates = append(n.out.ReadStates, ReadState{ID: id, Index: n.commit})
		} else {
			n.reads = append(n.reads, pendingRead{id: id})
		}
	}
	n.startReads()
	return true, n.ready()
}

// startReads begins a round for reads that have none. A new leader has to
// commit an entry of its own term first: until then, entries committed by
// earlier leaders may lie beyond its commit index.
func (n *Node) startReads() {
	if term, _ := n.log.term(n.commit); term != n.term {
		return
	}
	started := false
	for i := range n.reads {
		if n.reads[i].round == 0 {
			if !started {
				n.readRound++
				started = true
			}
			n.reads[i].round = n.readRound
			n.reads[i].index = n.commit
		}
	}
	if started {
		n.broadcast()
		n.confirmReads() // a single-node cluster needs no replies
	}
}

// confirmReads releases reads whose round a majority has answered.
func (n *Node) confirmReads() {
	acked := make([]uint64, 0, len(n.cfg.Peers))
	for _, peer := range n.cfg.Peers {
		if peer == n.cfg.ID {
			acked = append(acked, n.readRound)
		} else {
			acked = append(acked, n.progress[peer].ackedRound)
		}
	}
	confirmed := majorityValue(acked)
	for len(n.reads) > 0 && n.reads[0].round != 0 && n.reads[0].round <= confirmed {
		n.out.ReadStates = append(n.out.ReadStates, ReadState{ID: n.reads[0].id, Index: n.reads[0].index})
		n.reads = n.reads[1:]
	}
}
