package raft

import "slices"

// progress is what a leader knows about one follower's log.
type progress struct {
	match uint64 // the follower is known to match our log up to here
	next  uint64 // next index to send

	// While probing, the leader does not know where the logs match. It sends
	// from next, without moving next, until the follower accepts. Afterwards it
	// moves next as it sends, so new entries go out without waiting for acks.
	probing bool

	outgoing *outgoingSnapshot // nil unless the follower needs one

	ackedRound uint64 // latest read round this follower has answered
	heard      bool   // it answered since the last heardFromMajority
}

// appendAsLeader adds an entry of the current term to our own log.
func (n *Node) appendAsLeader(data []byte) {
	e := Entry{Index: n.log.lastIndex() + 1, Term: n.term, Data: data}
	n.log.append(e)
	n.out.Entries = append(n.out.Entries, e)
}

// heardFromMajority reports whether a majority, counting ourselves, answered
// since the last call. A leader asks once per election timeout and steps down
// if not (Ongaro's thesis, 6.2), because it cannot commit anything. Safety does
// not depend on this; it tells waiting clients to look elsewhere, and keeps
// their requests from piling up here.
func (n *Node) heardFromMajority() bool {
	heard := 1
	for _, peer := range n.cfg.Peers {
		if peer != n.cfg.ID && n.progress[peer].heard {
			heard++
		}
		n.progress[peer].heard = false
	}
	return heard >= n.majority()
}

// broadcast sends every follower an AppendEntries, which is also a heartbeat.
func (n *Node) broadcast() {
	n.heartbeatElapsed = 0
	for _, peer := range n.cfg.Peers {
		if peer != n.cfg.ID {
			n.sendAppend(peer)
		}
	}
}

// sendAppend sends a follower the entries it needs next, or a snapshot if
// those are no longer in the log.
func (n *Node) sendAppend(peer NodeID) {
	pr := n.progress[peer]
	prev := pr.next - 1
	prevTerm, known := n.log.term(prev)
	var entries []Entry
	switch {
	case pr.outgoing != nil:
		// Only a heartbeat. The follower has no use for entries yet.
		prevTerm = pr.outgoing.Term
	case !known:
		n.startSnapshot(peer)
		return
	default:
		entries = n.log.batch(pr.next, n.cfg.MaxEntries)
	}
	n.send(Message{
		Type: AppendEntries, To: peer,
		PrevLogIndex: prev, PrevLogTerm: prevTerm, Entries: entries,
		LeaderCommit: n.commit, ReadRound: n.readRound,
	})
	if !pr.probing {
		pr.next += uint64(len(entries))
	}
}

// handleAppendEntries accepts the sender as leader of the current term and
// adopts its entries if our logs match just before them (5.3).
func (n *Node) handleAppendEntries(m Message) {
	n.becomeFollower(m.Term, m.From)
	n.resetElectionTimer()
	reply := Message{Type: AppendEntriesReply, To: m.From, PrevLogIndex: m.PrevLogIndex, ReadRound: m.ReadRound}
	if conflict := n.conflictIndex(m.PrevLogIndex, m.PrevLogTerm); conflict != 0 {
		reply.ConflictIndex = conflict
		n.send(reply)
		return
	}
	n.adopt(m.Entries)
	// Only entries covered by this message are known to match the leader's
	// log, so the commit index must not go past them (Figure 2, step 5).
	verified := m.PrevLogIndex + uint64(len(m.Entries))
	n.commit = max(n.commit, min(m.LeaderCommit, verified))
	if n.commit >= n.incoming.Index {
		n.incoming = Snapshot{} // no longer needed
	}
	reply.Success = true
	reply.MatchIndex = verified
	n.send(reply)
}

// conflictIndex returns 0 if our log matches the leader's at prev. Otherwise it
// returns where the leader should resume. Skipping the whole conflicting term
// avoids one round trip per entry (end of 5.3).
func (n *Node) conflictIndex(prev, prevTerm uint64) uint64 {
	if prev > n.log.lastIndex() {
		return n.log.lastIndex() + 1
	}
	term, known := n.log.term(prev)
	if !known || term == prevTerm || n.cfg.Bugs.SkipPrevTermCheck {
		return 0 // unknown means compacted, hence committed, hence equal
	}
	return max(n.log.startOfTerm(prev), n.commit+1)
}

// adopt stores the leader's entries. It cuts our log only at a real conflict:
// cutting always would let a delayed old message remove newer entries that the
// leader already counts on.
func (n *Node) adopt(entries []Entry) {
	for i, e := range entries {
		if e.Index <= n.log.base {
			continue
		}
		if term, known := n.log.term(e.Index); known {
			if term == e.Term || n.cfg.Bugs.KeepConflicts {
				continue
			}
			n.log.truncateFrom(e.Index)
		}
		n.log.append(entries[i:]...)
		n.out.Entries = append(n.out.Entries, entries[i:]...)
		return
	}
}

func (n *Node) handleAppendReply(m Message) {
	if n.role != Leader {
		return
	}
	pr := n.progress[m.From]
	pr.heard = true
	if m.ReadRound > pr.ackedRound {
		pr.ackedRound = m.ReadRound
		n.confirmReads()
	}
	if m.Success {
		n.handleAccepted(m.From, pr, m.MatchIndex)
		return
	}
	// The logs are equal up to match, so a refusal there is an old message. So is
	// an answer to something other than the current probe.
	stale := m.PrevLogIndex <= pr.match || (pr.probing && m.PrevLogIndex != pr.next-1)
	// While a snapshot is on its way, a refusal only means that the follower
	// does not have all of it yet.
	if !stale && pr.outgoing == nil {
		pr.probing = true
		// The follower names the start of its whole conflicting term, which may
		// begin before match.
		pr.next = min(pr.next, max(m.ConflictIndex, pr.match+1))
		n.sendAppend(m.From)
	}
}

func (n *Node) handleAccepted(from NodeID, pr *progress, match uint64) {
	advanced := match > pr.match
	pr.match = max(pr.match, match)
	if pr.outgoing != nil && pr.match >= pr.outgoing.Index {
		pr.outgoing = nil
	}
	if pr.outgoing != nil {
		return // an old message
	}
	if pr.probing {
		pr.probing = false
		pr.next = pr.match + 1
	}
	pr.next = max(pr.next, pr.match+1)
	if advanced {
		n.maybeCommit()
	}
	if pr.next <= n.log.lastIndex() {
		n.sendAppend(from)
	}
}

// maybeCommit advances the commit index to the highest entry that a majority
// stores, provided that entry is from the current term (5.3, 5.4.2). An older
// entry on a majority can still be overwritten, as Figure 8 shows. Committing
// a current entry commits everything before it too.
func (n *Node) maybeCommit() {
	matches := make([]uint64, 0, len(n.cfg.Peers))
	for _, peer := range n.cfg.Peers {
		if peer == n.cfg.ID {
			matches = append(matches, n.log.lastIndex())
		} else {
			matches = append(matches, n.progress[peer].match)
		}
	}
	onMajority := majorityValue(matches)
	if onMajority <= n.commit {
		return
	}
	if term, _ := n.log.term(onMajority); term != n.term && !n.cfg.Bugs.CommitOldTerm {
		return
	}
	n.commit = onMajority
	n.startReads() // some may be waiting for the first commit of this term
}

// majorityValue returns the highest value that a majority has reached.
func majorityValue(values []uint64) uint64 {
	slices.Sort(values)
	return values[(len(values)-1)/2]
}
