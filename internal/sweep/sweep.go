// Package sweep runs many simulations in parallel. Each simulation stays
// single-threaded and shares nothing, so parallelism cannot affect a result.
package sweep

import (
	"sync"
	"sync/atomic"

	"github.com/gauriiiiiiiiiiii/quorum/internal/sim"
)

type Config struct {
	FirstSeed uint64
	Seeds     int
	Parallel  int // simulations at once; at least 1
	Nodes     int // 3, 5, or 0 to let each seed choose
	Options   sim.Options
}

// Run simulates Seeds consecutive seeds and returns their results in order.
func Run(cfg Config) []sim.Result {
	results := make([]sim.Result, cfg.Seeds)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range max(cfg.Parallel, 1) {
		wg.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= cfg.Seeds {
					return
				}
				results[i] = sim.RunSeed(cfg.FirstSeed+uint64(i), cfg.Nodes, cfg.Options)
			}
		})
	}
	wg.Wait()
	return results
}
