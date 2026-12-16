package real

import (
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
	"github.com/gauriiiiiiiiiiii/quorum/internal/real/raftpb"
)

func toWire(m raft.Message) *raftpb.Message {
	w := &raftpb.Message{
		Type: uint32(m.Type), From: uint64(m.From), To: uint64(m.To), Term: m.Term,
		LastLogIndex: m.LastLogIndex, LastLogTerm: m.LastLogTerm, Granted: m.Granted,
		PrevLogIndex: m.PrevLogIndex, PrevLogTerm: m.PrevLogTerm,
		LeaderCommit: m.LeaderCommit, ReadRound: m.ReadRound,
		Success: m.Success, MatchIndex: m.MatchIndex, ConflictIndex: m.ConflictIndex,
		Offset: m.Offset, Done: m.Done, SnapshotIndex: m.SnapshotIndex,
	}
	for _, e := range m.Entries {
		w.Entries = append(w.Entries, &raftpb.Entry{Index: e.Index, Term: e.Term, Data: e.Data})
	}
	if s := m.Snapshot; s != nil {
		w.Snapshot = &raftpb.Snapshot{Index: s.Index, Term: s.Term, Data: s.Data}
	}
	return w
}

func fromWire(w *raftpb.Message) raft.Message {
	m := raft.Message{
		Type: raft.MsgType(w.Type), From: raft.NodeID(w.From), To: raft.NodeID(w.To), Term: w.Term,
		LastLogIndex: w.LastLogIndex, LastLogTerm: w.LastLogTerm, Granted: w.Granted,
		PrevLogIndex: w.PrevLogIndex, PrevLogTerm: w.PrevLogTerm,
		LeaderCommit: w.LeaderCommit, ReadRound: w.ReadRound,
		Success: w.Success, MatchIndex: w.MatchIndex, ConflictIndex: w.ConflictIndex,
		Offset: w.Offset, Done: w.Done, SnapshotIndex: w.SnapshotIndex,
	}
	for _, e := range w.Entries {
		entry := raft.Entry{Index: e.Index, Term: e.Term}
		if len(e.Data) > 0 {
			entry.Data = e.Data
		}
		m.Entries = append(m.Entries, entry)
	}
	if s := w.Snapshot; s != nil {
		m.Snapshot = &raft.Snapshot{Index: s.Index, Term: s.Term, Data: s.Data}
	}
	return m
}
