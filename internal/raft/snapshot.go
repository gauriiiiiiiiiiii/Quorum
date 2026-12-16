package raft

// A snapshot travels in chunks (section 7, Figure 13). In one piece, a large
// one would hold up the heartbeats behind it for longer than an election
// timeout. The follower would stand for election, the leader would step down,
// and the next leader would have to start again.
//
// The leader sends one chunk at a time, and the next one when the follower says
// how much it has.

// chunkPatience is how many heartbeats a leader waits before it considers a
// chunk lost.
const chunkPatience = 5

// outgoingSnapshot is a snapshot on its way to a follower. It stays the same
// even if this node takes a newer one meanwhile.
type outgoingSnapshot struct {
	Snapshot
	offset  uint64 // how much of it the follower has
	waiting int    // heartbeats since the last chunk was sent
}

func (n *Node) startSnapshot(peer NodeID) {
	pr := n.progress[peer]
	pr.outgoing = &outgoingSnapshot{Snapshot: n.snapshot}
	pr.next = n.snapshot.Index + 1
	pr.probing = true
	n.sendChunk(peer)
}

func (n *Node) sendChunk(peer NodeID) {
	out := n.progress[peer].outgoing
	out.waiting = 0
	total := uint64(len(out.Data))
	end := min(out.offset+uint64(n.cfg.SnapshotChunk), total)
	n.send(Message{
		Type: InstallSnapshot, To: peer,
		Snapshot: &Snapshot{Index: out.Index, Term: out.Term, Data: out.Data[out.offset:end:end]},
		Offset:   out.offset, Done: end == total,
	})
}

// resendChunks repeats chunks that got no answer for a while. It is called once
// per heartbeat.
func (n *Node) resendChunks() {
	for _, peer := range n.cfg.Peers {
		if out := n.progress[peer].outgoing; out != nil {
			if out.waiting++; out.waiting >= chunkPatience {
				n.sendChunk(peer)
			}
		}
	}
}

// handleSnapshotReply sends the next chunk. The follower can also have less than
// we thought, if it restarted. An old answer looks the same, so in that case
// the next chunk waits for resendChunks.
func (n *Node) handleSnapshotReply(m Message) {
	if n.role != Leader {
		return
	}
	pr := n.progress[m.From]
	pr.heard = true
	if pr.outgoing == nil || pr.outgoing.Index != m.SnapshotIndex {
		return
	}
	progressed := m.Offset > pr.outgoing.offset
	pr.outgoing.offset = m.Offset
	if progressed {
		n.sendChunk(m.From)
	}
}

// handleInstallSnapshot collects the chunks of the leader's snapshot. Once it is
// complete, it replaces the beginning of our log.
func (n *Node) handleInstallSnapshot(m Message) {
	n.becomeFollower(m.Term, m.From)
	n.resetElectionTimer()
	chunk := m.Snapshot
	if chunk.Index <= n.commit {
		n.send(Message{Type: AppendEntriesReply, To: m.From, Success: true, MatchIndex: n.commit})
		return
	}
	if n.incoming.Index != chunk.Index {
		n.incoming = Snapshot{Index: chunk.Index, Term: chunk.Term}
	}
	fits := m.Offset == uint64(len(n.incoming.Data))
	if fits {
		n.incoming.Data = append(n.incoming.Data, chunk.Data...)
	}
	if !fits || !m.Done {
		n.send(Message{Type: InstallSnapshotReply, To: m.From,
			SnapshotIndex: chunk.Index, Offset: uint64(len(n.incoming.Data))})
		return
	}
	snap := n.incoming
	n.incoming = Snapshot{}
	if term, known := n.log.term(snap.Index); !known || term != snap.Term {
		n.log = raftLog{base: snap.Index, baseTerm: snap.Term}
	}
	n.snapshot = snap
	n.commit, n.handed = snap.Index, snap.Index
	n.out.Snapshot = &snap
	n.send(Message{Type: AppendEntriesReply, To: m.From, Success: true, MatchIndex: snap.Index})
}
