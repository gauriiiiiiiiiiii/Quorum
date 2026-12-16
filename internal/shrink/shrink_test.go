package shrink

import (
	"errors"
	"slices"
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/bugs"
	"github.com/gauriiiiiiiiiiii/quorum/internal/check"
	"github.com/gauriiiiiiiiiiii/quorum/internal/sim"
)

// minimize must find exactly the items that matter, wherever they are.
func TestMinimizeFindsTheCulprits(t *testing.T) {
	for _, culprits := range [][]int{{0}, {99}, {3, 50}, {10, 11, 12, 97}, {}} {
		runs := 0
		got := minimize(100, func(keep []bool) bool {
			runs++
			return !slices.ContainsFunc(culprits, func(i int) bool { return !keep[i] })
		})
		var left []int
		for i, k := range got {
			if k {
				left = append(left, i)
			}
		}
		if !slices.Equal(left, culprits) {
			t.Errorf("kept %v, want %v", left, culprits)
		}
		if runs > 300 {
			t.Errorf("culprits %v: needed %d runs for 100 items", culprits, runs)
		}
	}
}

func TestShrinkKeepsTheFailure(t *testing.T) {
	opts := sim.Options{Bugs: bugs.Flags{SkipPrevTermCheck: true}}
	seed := uint64(1)
	for sim.RunSeed(seed, 0, opts).Violation == nil {
		seed++
	}
	plan := sim.GeneratePlan(seed, 0)
	res, err := Shrink(seed, plan, opts)
	if err != nil {
		t.Fatal(err)
	}
	if res.ItemsAfter >= res.ItemsBefore {
		t.Errorf("items %d -> %d, want fewer", res.ItemsBefore, res.ItemsAfter)
	}
	again := sim.Run(seed, res.Plan, opts)
	if check.Name(again.Violation) != res.Check || again.Hash != res.After.Hash {
		t.Errorf("the shrunk plan gives %v, want the same %s failure", again.Violation, res.Check)
	}
	if len(plan.Faults) != len(sim.GeneratePlan(seed, 0).Faults) {
		t.Error("the original plan was modified")
	}
}

func TestShrinkRefusesPassingSeed(t *testing.T) {
	if _, err := Shrink(1, sim.GeneratePlan(1, 0), sim.Options{}); !errors.Is(err, ErrPasses) {
		t.Errorf("got %v, want ErrPasses", err)
	}
}
