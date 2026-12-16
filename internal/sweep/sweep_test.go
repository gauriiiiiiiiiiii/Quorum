package sweep

import (
	"reflect"
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/bugs"
	"github.com/gauriiiiiiiiiiii/quorum/internal/sim"
)

func TestRunCoversEverySeedInOrder(t *testing.T) {
	results := Run(Config{FirstSeed: 5, Seeds: 20, Parallel: 4})
	if len(results) != 20 {
		t.Fatalf("%d results, want 20", len(results))
	}
	for i, res := range results {
		if want := uint64(5 + i); res.Seed != want {
			t.Errorf("result %d is for seed %d, want %d", i, res.Seed, want)
		}
	}
}

func TestParallelismDoesNotChangeResults(t *testing.T) {
	cfg := Config{FirstSeed: 1, Seeds: 30, Options: sim.Options{Bugs: bugs.Flags{ResetVoteSameTerm: true}}}
	cfg.Parallel = 1
	serial := Run(cfg)
	cfg.Parallel = 8
	if !reflect.DeepEqual(serial, Run(cfg)) {
		t.Error("parallel and serial sweeps differ")
	}
}
