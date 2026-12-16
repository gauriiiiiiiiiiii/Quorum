package sim

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"strings"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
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

func (t *trace) mixMessage(m raft.Message) {
	t.mix(uint64(m.Type), uint64(m.From), uint64(m.To), m.Term,
		m.LastLogIndex, m.LastLogTerm, bit(m.Granted), bit(m.Success))
}

func bit(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

func (t *trace) line(at Time, who, what, change string) {
	t.lines = append(t.lines, strings.TrimRight(fmt.Sprintf("%10v  %-3s  %-44s  %s", at, who, what, change), " "))
}

func nodeName(id raft.NodeID) string { return fmt.Sprintf("n%d", id) }

// nodeEvent records that a node handled a tick or a message.
func (t *trace) nodeEvent(e event, before, after raft.Status) {
	t.mix(uint64(e.at), uint64(e.kind), uint64(e.node))
	t.mix(uint64(after.Role), after.Term, uint64(after.VotedFor), uint64(after.Leader))
	if e.kind == evDeliver {
		t.mixMessage(e.msg)
	}
	if !t.keep {
		return
	}
	change := describeChange(before, after)
	if e.kind == evDeliver {
		t.line(e.at, nodeName(e.node), "recv "+describeMessage(e.msg), change)
	} else if change != "" { // idle ticks are noise
		t.line(e.at, nodeName(e.node), "election timeout", change)
	}
}

// lost records that a message was never delivered, and why.
func (t *trace) lost(at Time, m raft.Message, why string) {
	t.mix(uint64(at), 0)
	t.mixMessage(m)
	if t.keep {
		t.line(at, "net", fmt.Sprintf("lost (%s) to n%d: %s", why, m.To, describeMessage(m)), "")
	}
}

func (t *trace) fault(e event, f Fault) {
	t.mix(uint64(e.at), uint64(e.kind), uint64(e.fault))
	if t.keep {
		verb := "start: "
		if e.kind == evFaultEnd {
			verb = "end: "
		}
		t.line(e.at, "sim", verb+f.String(), "")
	}
}

func describeMessage(m raft.Message) string {
	s := fmt.Sprintf("%v from n%d, term %d", m.Type, m.From, m.Term)
	switch {
	case m.Type == raft.RequestVoteReply && m.Granted:
		s += ", granted"
	case m.Type == raft.RequestVoteReply:
		s += ", refused"
	case m.Type == raft.AppendEntriesReply && !m.Success:
		s += ", refused"
	}
	return s
}

func describeChange(before, after raft.Status) string {
	var parts []string
	if before.Role != after.Role {
		parts = append(parts, fmt.Sprintf("%v->%v", before.Role, after.Role))
	}
	if before.Term != after.Term {
		parts = append(parts, fmt.Sprintf("term %d->%d", before.Term, after.Term))
	}
	if before.VotedFor != after.VotedFor {
		parts = append(parts, fmt.Sprintf("vote %s->%s", orNone(before.VotedFor), orNone(after.VotedFor)))
	}
	if before.Leader != after.Leader {
		parts = append(parts, fmt.Sprintf("leader %s->%s", orNone(before.Leader), orNone(after.Leader)))
	}
	return strings.Join(parts, ", ")
}

func orNone(id raft.NodeID) string {
	if id == raft.None {
		return "none"
	}
	return nodeName(id)
}
