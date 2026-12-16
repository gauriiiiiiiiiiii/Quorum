// Package bugs defines planted bugs. Each one breaks a specific Raft rule so
// that tests can prove the simulator notices. All are off by default.
package bugs

import "fmt"

// Flags selects planted bugs. It is passed through config, not held in
// globals, so parallel simulations in one process can differ.
type Flags struct {
	// VoteBeforePersist sends messages before the term and vote they depend on
	// are on disk. After a crash the node can vote again in the same term.
	VoteBeforePersist bool
	// CommitOldTerm commits entries from earlier terms by counting replicas,
	// which Figure 8 of the paper shows to be unsafe.
	CommitOldTerm bool
	// SkipPrevTermCheck accepts AppendEntries without comparing prevLogTerm.
	SkipPrevTermCheck bool
	// ApplyUncommitted applies entries as soon as they are in the log.
	ApplyUncommitted bool
	// ForgetSessions leaves the client dedup table out of snapshots.
	ForgetSessions bool
	// LocalReads lets a leader answer reads without checking that it still is
	// the leader.
	LocalReads bool
	// KeepConflicts makes a follower keep its own entry when the leader sends
	// a different one for the same index.
	KeepConflicts bool
	// ResetVoteSameTerm forgets votedFor whenever a node (re)enters follower
	// state, even if the term did not change. The node can then vote twice in
	// one term.
	ResetVoteSameTerm bool
}

// The order follows the list in docs/DESIGN.md, section 9.
var catalogue = []struct {
	name  string
	flags Flags
}{
	{"vote-before-persist", Flags{VoteBeforePersist: true}},
	{"commit-old-term", Flags{CommitOldTerm: true}},
	{"skip-prev-term-check", Flags{SkipPrevTermCheck: true}},
	{"apply-uncommitted", Flags{ApplyUncommitted: true}},
	{"forget-sessions", Flags{ForgetSessions: true}},
	{"local-reads", Flags{LocalReads: true}},
	{"keep-conflicts", Flags{KeepConflicts: true}},
	{"reset-vote-same-term", Flags{ResetVoteSameTerm: true}},
}

// Names lists the planted bugs accepted by Parse.
func Names() []string {
	var names []string
	for _, b := range catalogue {
		names = append(names, b.name)
	}
	return names
}

// Parse turns a bug's name into flags. The empty name means no bugs.
func Parse(name string) (Flags, error) {
	if name == "" {
		return Flags{}, nil
	}
	for _, b := range catalogue {
		if b.name == name {
			return b.flags, nil
		}
	}
	return Flags{}, fmt.Errorf("unknown bug %q, want one of %v", name, Names())
}
