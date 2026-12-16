// Package test holds whole-system tests: many seeds through the simulator.
package test

import (
	"runtime"
	"strings"
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/bugs"
	"github.com/gauriiiiiiiiiiii/quorum/internal/check"
	"github.com/gauriiiiiiiiiiii/quorum/internal/sim"
	"github.com/gauriiiiiiiiiiii/quorum/internal/sweep"
)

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
		{"reset-vote-same-term", check.OneVotePerTerm, 200},
	}
	for _, tt := range tests {
		t.Run(tt.bug, func(t *testing.T) {
			flags, err := bugs.Parse(tt.bug)
			if err != nil {
				t.Fatal(err)
			}
			results := sweep.Run(sweep.Config{
				FirstSeed: 1, Seeds: tt.budget, Parallel: runtime.NumCPU(),
				Options: sim.Options{Bugs: flags},
			})
			caught, firstSeed := 0, uint64(0)
			for _, res := range results {
				if res.Violation != nil && strings.HasPrefix(res.Violation.Error(), tt.wantCheck) {
					caught++
					if firstSeed == 0 {
						firstSeed = res.Seed
					}
				}
			}
			if caught == 0 {
				t.Fatalf("not caught by %s in %d seeds", tt.wantCheck, tt.budget)
			}
			t.Logf("caught by %d of %d seeds, first by seed %d", caught, tt.budget, firstSeed)
		})
	}
}
