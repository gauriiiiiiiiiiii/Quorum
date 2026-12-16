package check

import (
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

func entries(first uint64, terms ...uint64) []raft.Entry {
	var es []raft.Entry
	for i, term := range terms {
		es = append(es, raft.Entry{Index: first + uint64(i), Term: term, Data: []byte{byte(term)}})
	}
	return es
}

func leaderAt(id raft.NodeID, term, commit uint64) raft.Status {
	return raft.Status{ID: id, Role: raft.Leader, Term: term, Commit: commit}
}

// steps runs checks in order and returns the first violation.
func steps(fs ...func(c *Replication) error) error {
	c := NewReplication()
	for _, f := range fs {
		if err := f(c); err != nil {
			return err
		}
	}
	return nil
}

func persist(id raft.NodeID, es []raft.Entry) func(*Replication) error {
	return func(c *Replication) error { return c.OnPersisted(id, es) }
}

func install(id raft.NodeID, index, term uint64, rest ...raft.Entry) func(*Replication) error {
	return func(c *Replication) error {
		return c.OnLogReplaced(id, raft.State{
			Snapshot: raft.Snapshot{Index: index, Term: term}, LogBase: index, LogBaseTerm: term, Entries: rest,
		})
	}
}

func status(st raft.Status) func(*Replication) error {
	return func(c *Replication) error { return c.OnStatus(st) }
}

// apply has the node save e, if needed, and apply it.
func apply(id raft.NodeID, e raft.Entry, hash, commit uint64) func(*Replication) error {
	return func(c *Replication) error {
		if c.log(id).last() < e.Index {
			c.logs[id] = &nodeLog{base: e.Index - 1}
			if err := c.OnPersisted(id, []raft.Entry{e}); err != nil {
				return err
			}
		}
		return c.OnApplied(raft.Status{ID: id, Term: e.Term, Commit: commit}, e, hash)
	}
}

func TestReplicationChecks(t *testing.T) {
	other := entries(1, 1)[0]
	other.Data = []byte("other")
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"same logs", steps(persist(1, entries(1, 1, 2)), persist(2, entries(1, 1, 2))), ""},
		{"different uncommitted tails are fine", steps(persist(1, entries(1, 1, 2)), persist(2, entries(1, 1, 3))), ""},
		{"same index and term, different data", steps(persist(1, entries(1, 1)), persist(2, []raft.Entry{other})), LogMatching},
		{"same last entry, different history", steps(persist(1, entries(1, 1, 3)), persist(2, entries(1, 2, 3))), LogMatching},
		{"a replaced suffix is forgotten", steps(
			persist(1, entries(1, 1, 2, 2)), persist(1, entries(2, 3)), persist(2, entries(1, 1, 3))), ""},

		{"later leader has the committed entry", steps(
			persist(1, entries(1, 1)), status(leaderAt(1, 1, 1)),
			persist(2, entries(1, 1)), status(leaderAt(2, 2, 0))), ""},
		{"later leader misses a committed entry", steps(
			persist(1, entries(1, 1)), status(leaderAt(1, 1, 1)), status(leaderAt(2, 2, 0))), LeaderCompleteness},
		{"a leader of an older term may miss it", steps(
			persist(1, entries(1, 5)), status(leaderAt(1, 5, 1)), status(leaderAt(2, 3, 0))), ""},
		{"a committed entry changes", steps(
			persist(1, entries(1, 1)), status(leaderAt(1, 1, 1)), persist(1, entries(1, 2)), status(leaderAt(1, 2, 1))), CommittedNeverChanges},
		{"commit index goes back", steps(
			persist(1, entries(1, 1, 1)), status(leaderAt(1, 1, 2)), status(leaderAt(1, 1, 1))), CommittedNeverChanges},

		{"same entries applied", steps(apply(1, entries(1, 1)[0], 9, 1), apply(2, entries(1, 1)[0], 9, 1)), ""},
		{"different entries applied", steps(apply(1, entries(1, 1)[0], 9, 1), apply(2, entries(1, 2)[0], 9, 1)), StateMachineSafety},
		{"same entry, different state", steps(apply(1, entries(1, 1)[0], 9, 1), apply(2, entries(1, 1)[0], 8, 1)), SameState},
		{"applied before commit", steps(apply(1, entries(3, 1)[0], 9, 2)), StateMachineSafety},

		{"snapshot then next entry matches", steps(
			persist(1, entries(1, 1, 1, 2)), install(2, 2, 1), persist(2, entries(3, 2))), ""},
		{"snapshot and later entries at once", steps(
			persist(1, entries(1, 1, 1, 2)), persist(2, entries(1, 1)), install(2, 2, 1, entries(3, 2)...)), ""},
		{"snapshot of an unknown entry", steps(install(2, 2, 1)), LogMatching},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Name(tt.err); got != tt.want {
				t.Errorf("got %q (%v), want %q", got, tt.err, tt.want)
			}
		})
	}
}

// A leader commits, applies and starts a snapshot in one step, then crashes
// before anyone looks at its status. After the restart only the snapshot is
// left of those entries. The simulator found this as a false alarm.
func TestCommitSeenOnlyWhenApplied(t *testing.T) {
	log := entries(1, 1, 1, 1)
	err := steps(
		persist(1, log), persist(2, log),
		apply(1, log[0], 7, 3), apply(1, log[1], 8, 3), apply(1, log[2], 9, 3),
		func(c *Replication) error {
			return c.OnRestart(1, raft.State{Snapshot: raft.Snapshot{Index: 3, Term: 1}, LogBase: 3, LogBaseTerm: 1})
		},
		status(raft.Status{ID: 1, Term: 1, Commit: 3}),
		status(raft.Status{ID: 2, Term: 1, Commit: 2}),
	)
	if err != nil {
		t.Error(err)
	}
}

func TestCommitOfUnknownEntryIsReported(t *testing.T) {
	if err := steps(status(leaderAt(1, 1, 2))); Name(err) != CommittedNeverChanges {
		t.Errorf("got %v, want a violation", err)
	}
}

func TestRestartReloadsTheLog(t *testing.T) {
	c := NewReplication()
	if err := c.OnPersisted(1, entries(1, 1, 1, 1)); err != nil {
		t.Fatal(err)
	}
	// The commit index is not stored, so it may start again from the snapshot.
	if err := c.OnStatus(leaderAt(1, 1, 3)); err != nil {
		t.Fatal(err)
	}
	if err := c.OnRestart(1, raft.State{Entries: entries(1, 1, 1, 1)}); err != nil {
		t.Fatal(err)
	}
	if err := c.OnStatus(raft.Status{ID: 1, Term: 1}); err != nil {
		t.Error(err)
	}
	if err := c.OnPersisted(1, entries(4, 2)); err != nil {
		t.Error(err)
	}
}
