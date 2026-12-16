package sim

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"strings"

	"github.com/gauriiiiiiiiiiii/quorum/internal/driver"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
	"github.com/gauriiiiiiiiiiii/quorum/internal/workload"
)

// trace fingerprints a run. Every event and the state it led to goes into one
// hash, so two runs with equal hashes did the same things in the same order.
// Readable lines are kept only on request, because they are slow to build.
type trace struct {
	hash  hash.Hash
	buf   []byte
	keep  bool
	lines []string
}

func newTrace(seed uint64, plan Plan, keep bool) *trace {
	t := &trace{hash: sha256.New(), keep: keep}
	fmt.Fprintf(t.hash, "seed %d plan %+v", seed, plan)
	return t
}

func (t *trace) sum() string { return fmt.Sprintf("%x", t.hash.Sum(nil)) }

func (t *trace) mix(values ...uint64) {
	t.buf = t.buf[:0]
	for _, v := range values {
		t.buf = binary.LittleEndian.AppendUint64(t.buf, v)
	}
	t.hash.Write(t.buf)
}

func (t *trace) mixBytes(b []byte) {
	t.mix(uint64(len(b)))
	t.hash.Write(b)
}

func (t *trace) mixMessage(m raft.Message) {
	t.mix(uint64(m.Type), uint64(m.From), uint64(m.To), m.Term,
		m.LastLogIndex, m.LastLogTerm, bit(m.Granted),
		m.PrevLogIndex, m.PrevLogTerm, m.LeaderCommit, m.ReadRound,
		bit(m.Success), m.MatchIndex, m.ConflictIndex,
		m.Offset, bit(m.Done), m.SnapshotIndex, uint64(len(m.Entries)))
	for _, e := range m.Entries {
		t.mix(e.Index, e.Term)
		t.mixBytes(e.Data)
	}
	if m.Snapshot != nil {
		t.mix(m.Snapshot.Index, m.Snapshot.Term)
		t.mixBytes(m.Snapshot.Data)
	}
}

func (t *trace) mixStatus(s raft.Status) {
	t.mix(uint64(s.Role), s.Term, uint64(s.VotedFor), uint64(s.Leader), s.LastIndex, s.Commit)
}

func (t *trace) mixReply(r driver.Reply) {
	t.mix(r.ID, uint64(r.Status), uint64(r.Leader), bit(r.Result.OK), bit(r.Result.Found), bit(r.Result.Stale))
	t.mixBytes([]byte(r.Result.Value))
}

func bit(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

func (t *trace) line(at Time, who, what, change string) {
	line := fmt.Sprintf("%10v  %-3s  %s", at, who, what)
	if change != "" {
		line = fmt.Sprintf("%-78s  | %s", line, change)
	}
	t.lines = append(t.lines, line)
}

func nodeName(id raft.NodeID) string { return fmt.Sprintf("n%d", id) }

// nodeInput hashes what a node is about to handle.
func (t *trace) nodeInput(e event) {
	t.mix(uint64(e.at), uint64(e.kind), uint64(e.node), e.boot)
	switch e.kind {
	case evMessage:
		t.mixMessage(e.message)
	case evRequest:
		t.mix(e.request.ID)
		t.mixBytes(e.request.Command.Encode())
	}
}

// nodeOutcome hashes the state the node is in afterwards, and adds a line.
func (t *trace) nodeOutcome(e event, before, after raft.Status) {
	t.mixStatus(after)
	if !t.keep {
		return
	}
	change := describeChange(before, after)
	what := ""
	switch e.kind {
	case evTick:
		what = "timer"
	case evSyncDone:
		what = "disk sync done"
	case evMessage:
		what = describeMessage(e.message)
	case evRequest:
		what = describeRequest(e.request)
	}
	routine := e.kind == evTick || e.kind == evSyncDone
	if !routine || change != "" {
		t.line(e.at, nodeName(e.node), what, change)
	}
}

// node records something that happened to a node from outside.
func (t *trace) node(at Time, id raft.NodeID, what string, before, after raft.Status) {
	t.mix(uint64(at), uint64(id))
	t.mixStatus(after)
	if t.keep {
		t.line(at, nodeName(id), what, describeChange(before, after))
	}
}

// lost records that a message or request was never delivered, and why.
func (t *trace) lost(e event, why string) {
	t.mix(uint64(e.at), uint64(e.kind), uint64(e.node), 0)
	what := ""
	switch e.kind {
	case evMessage:
		t.mixMessage(e.message)
		what = describeMessage(e.message)
	case evRequest:
		t.mix(e.request.ID)
		what = describeRequest(e.request)
	}
	if t.keep {
		t.line(e.at, "net", fmt.Sprintf("lost (%s) to n%d: %s", why, e.node, what), "")
	}
}

func (t *trace) reply(e event, outcome workload.Outcome) {
	t.mix(uint64(e.at), uint64(e.kind), uint64(e.from))
	t.mixReply(e.reply)
	if !t.keep || outcome == workload.Ignore {
		return
	}
	what := fmt.Sprintf("answer from n%d: %v", e.from, e.reply.Status)
	if e.reply.Status == driver.OK {
		what += ", " + e.reply.Result.String()
	}
	t.line(e.at, fmt.Sprintf("c%d", e.client), what, "")
}

func (t *trace) fault(e event, f Fault) {
	t.mix(uint64(e.at), uint64(e.kind), uint64(e.fault))
	if t.keep {
		verb := "START "
		if e.kind == evFaultEnd {
			verb = "END   "
		}
		t.line(e.at, "sim", verb+f.String(), "")
	}
}

func describeMessage(m raft.Message) string {
	s := fmt.Sprintf("%v from n%d, term %d", m.Type, m.From, m.Term)
	switch m.Type {
	case raft.RequestVote:
		s += fmt.Sprintf(", log ends at %d/t%d", m.LastLogIndex, m.LastLogTerm)
	case raft.RequestVoteReply:
		s += ", refused"
		if m.Granted {
			s = strings.TrimSuffix(s, "refused") + "granted"
		}
	case raft.AppendEntries:
		s += fmt.Sprintf(", after %d/t%d", m.PrevLogIndex, m.PrevLogTerm)
		if len(m.Entries) > 0 {
			first, last := m.Entries[0], m.Entries[len(m.Entries)-1]
			s += fmt.Sprintf(" add %d/t%d..%d/t%d", first.Index, first.Term, last.Index, last.Term)
		}
		s += fmt.Sprintf(", commit %d", m.LeaderCommit)
	case raft.AppendEntriesReply:
		if m.Success {
			s += fmt.Sprintf(", match %d", m.MatchIndex)
		} else {
			s += fmt.Sprintf(", refused, resume at %d", m.ConflictIndex)
		}
	case raft.InstallSnapshot:
		s += fmt.Sprintf(", up to %d/t%d, bytes %d to %d", m.Snapshot.Index, m.Snapshot.Term,
			m.Offset, m.Offset+uint64(len(m.Snapshot.Data)))
		if m.Done {
			s += ", the last"
		}
	case raft.InstallSnapshotReply:
		s += fmt.Sprintf(", has %d bytes of the one up to %d", m.Offset, m.SnapshotIndex)
	}
	return s
}

func describeChange(before, after raft.Status) string {
	var parts []string
	add := func(changed bool, format string, args ...any) {
		if changed {
			parts = append(parts, fmt.Sprintf(format, args...))
		}
	}
	add(before.Role != after.Role, "%v->%v", before.Role, after.Role)
	add(before.Term != after.Term, "term %d->%d", before.Term, after.Term)
	add(before.VotedFor != after.VotedFor, "vote %s->%s", orNone(before.VotedFor), orNone(after.VotedFor))
	add(before.Leader != after.Leader, "leader %s->%s", orNone(before.Leader), orNone(after.Leader))
	add(before.LastIndex != after.LastIndex, "last %d->%d", before.LastIndex, after.LastIndex)
	add(before.Commit != after.Commit, "commit %d->%d", before.Commit, after.Commit)
	return strings.Join(parts, ", ")
}

func orNone(id raft.NodeID) string {
	if id == raft.None {
		return "none"
	}
	return nodeName(id)
}
