// Package test holds whole-system tests: many seeds through the simulator.
package test

import (
	"os"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/bugs"
	"github.com/gauriiiiiiiiiiii/quorum/internal/check"
	"github.com/gauriiiiiiiiiiii/quorum/internal/sim"
	"github.com/gauriiiiiiiiiiii/quorum/internal/sweep"
)

func TestMain(m *testing.M) {
	debug.SetGCPercent(800) // simulations make much garbage and need little memory
	os.Exit(m.Run())
}

func TestSeedsPass(t *testing.T) {
	seeds := 1000
	if testing.Short() {
		seeds = 100
	}
	results := sweep.Run(sweep.Config{FirstSeed: 1, Seeds: seeds, Parallel: runtime.NumCPU()})
	for _, res := range results {
		if res.Violation != nil {
			t.Errorf("seed %d, at %v: %v", res.Seed, res.At, res.Violation)
		}
	}
}

func TestEverySeedIsDeterministic(t *testing.T) {
	seeds := 1000
	if testing.Short() {
		seeds = 100
	}
	cfg := sweep.Config{FirstSeed: 1, Seeds: seeds, Parallel: runtime.NumCPU()}
	first, second := sweep.Run(cfg), sweep.Run(cfg)
	for i := range first {
		if first[i].Hash != second[i].Hash {
			t.Errorf("seed %d: two runs gave different traces", first[i].Seed)
		}
	}
}

func TestPlantedBugsAreCaught(t *testing.T) {
	tests := []struct {
		bug       string
		wantCheck string
		budget    int // seeds
	}{
		{"vote-before-persist", check.OneVotePerTerm, 1000},
		{"commit-old-term", check.LeaderCompleteness, 1000},
		{"skip-prev-term-check", check.LogMatching, 1000},
		{"apply-uncommitted", check.StateMachineSafety, 1000},
		{"forget-sessions", check.SameState, 1000},
		{"local-reads", check.Linearizability, 1000},
		{"keep-conflicts", check.LeaderCompleteness, 1000},
		{"reset-vote-same-term", check.OneVotePerTerm, 1000},
	}
	for _, tt := range tests {
		t.Run(tt.bug, func(t *testing.T) {
			flags, err := bugs.Parse(tt.bug)
			if err != nil {
				t.Fatal(err)
			}
			// Small batches, to stop soon after the first hit.
			const batch = 50
			for first := 1; first <= tt.budget; first += batch {
				for _, res := range sweep.Run(sweep.Config{
					FirstSeed: uint64(first), Seeds: batch, Parallel: runtime.NumCPU(),
					Options: sim.Options{Bugs: flags},
				}) {
					if check.Name(res.Violation) == tt.wantCheck {
						t.Logf("caught by seed %d: %v", res.Seed, res.Violation)
						return
					}
				}
			}
			t.Fatalf("not caught by %s in %d seeds", tt.wantCheck, tt.budget)
		})
	}
}
