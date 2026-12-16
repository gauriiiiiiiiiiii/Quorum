// Package bugs defines planted bugs. Each one breaks a specific Raft rule so
// that tests can prove the simulator notices. All are off by default.
package bugs

import "fmt"

// Flags selects planted bugs. It is passed through config, not held in
// globals, so parallel simulations in one process can differ.
type Flags struct {
	// ResetVoteSameTerm forgets votedFor whenever a node (re)enters follower
	// state, even if the term did not change. The node can then vote twice in
	// one term.
	ResetVoteSameTerm bool
}

var catalogue = []struct {
	name  string
	flags Flags
}{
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
