package check

import (
	"strings"
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

func grant(from, to raft.NodeID, term uint64) raft.Message {
	return raft.Message{Type: raft.RequestVoteReply, From: from, To: to, Term: term, Granted: true}
}

func TestElectionOnSend(t *testing.T) {
	voteRequest := raft.Message{Type: raft.RequestVote, From: 1, To: 2, Term: 3}
	refusal := raft.Message{Type: raft.RequestVoteReply, From: 1, To: 3, Term: 3}
	tests := []struct {
		name string
		msgs []raft.Message
		want string // violated check, or "" for none
	}{
		{"one grant repeated", []raft.Message{grant(1, 2, 3), grant(1, 2, 3)}, ""},
		{"grants in different terms", []raft.Message{grant(1, 2, 3), grant(1, 3, 4)}, ""},
		{"grants by different nodes", []raft.Message{grant(1, 2, 3), grant(4, 3, 3)}, ""},
		{"a refusal is not a vote", []raft.Message{grant(1, 2, 3), refusal}, ""},
		{"two grants in one term", []raft.Message{grant(1, 2, 3), grant(1, 3, 3)}, OneVotePerTerm},
		{"standing counts as a vote for itself", []raft.Message{voteRequest, grant(1, 2, 3)}, OneVotePerTerm},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewElection()
			var err error
			for _, m := range tt.msgs {
				if err == nil {
					err = c.OnSend(m)
				}
			}
			requireViolation(t, err, tt.want)
		})
	}
}

func TestElectionOnStatus(t *testing.T) {
	leader := func(id raft.NodeID, term uint64) raft.Status {
		return raft.Status{ID: id, Role: raft.Leader, Term: term}
	}
	follower := func(id raft.NodeID, term uint64) raft.Status {
		return raft.Status{ID: id, Term: term}
	}
	tests := []struct {
		name     string
		statuses []raft.Status
		want     string
	}{
		{"one leader seen repeatedly", []raft.Status{leader(1, 2), leader(1, 2)}, ""},
		{"old and new leader in different terms", []raft.Status{leader(1, 2), leader(2, 3), leader(1, 2)}, ""},
		{"two leaders in one term", []raft.Status{leader(1, 2), leader(2, 2)}, OneLeaderPerTerm},
		{"term goes up", []raft.Status{follower(1, 2), follower(1, 5)}, ""},
		{"term goes down", []raft.Status{follower(1, 5), follower(2, 1), follower(1, 4)}, TermNeverDecreases},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewElection()
			var err error
			for _, s := range tt.statuses {
				if err == nil {
					err = c.OnStatus(s)
				}
			}
			requireViolation(t, err, tt.want)
		})
	}
}

func requireViolation(t *testing.T, err error, want string) {
	t.Helper()
	switch {
	case want == "" && err != nil:
		t.Fatalf("unexpected violation: %v", err)
	case want != "" && (err == nil || !strings.HasPrefix(err.Error(), want)):
		t.Fatalf("got %v, want a %q violation", err, want)
	}
}
