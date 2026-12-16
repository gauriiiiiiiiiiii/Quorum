package main

import (
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"time"

	"github.com/spf13/cobra"

	"github.com/gauriiiiiiiiiiii/quorum/internal/sweep"
)

// maxReported keeps a badly broken build from flooding the terminal.
const maxReported = 10

func newSweepCommand() *cobra.Command {
	var cluster clusterFlags
	var first uint64
	var seeds, parallel int
	cmd := &cobra.Command{
		Use:   "sweep",
		Short: "Run many seeds in parallel and list the ones that fail",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			opts, err := cluster.options()
			if err != nil {
				return err
			}
			if seeds < 1 || parallel < 1 {
				return errors.New("--seeds and --parallel must be at least 1")
			}
			// Simulations make a lot of short-lived garbage and need little
			// memory, so let the collector run less often.
			debug.SetGCPercent(800)
			start := time.Now()
			results := sweep.Run(sweep.Config{
				FirstSeed: first, Seeds: seeds, Parallel: parallel,
				Nodes: cluster.nodes, Options: opts,
			})
			elapsed := time.Since(start)

			out := cmd.OutOrStdout()
			failed, events, simulated := 0, 0, 0.0
			for _, res := range results {
				events += res.Events
				simulated += res.At.Seconds()
				if res.Violation == nil {
					continue
				}
				failed++
				if failed <= maxReported {
					fmt.Fprintf(out, "seed %d at %v: %v\n  replay: %s\n",
						res.Seed, res.At, res.Violation, cluster.replayCommand(res.Seed))
				}
			}
			if failed > maxReported {
				fmt.Fprintf(out, "... and %d more\n", failed-maxReported)
			}
			fmt.Fprintf(out, "%d seeds, %d failed, %d events, %.0f simulated seconds in %.2fs\n",
				seeds, failed, events, simulated, elapsed.Seconds())
			if failed > 0 {
				return fmt.Errorf("%d of %d seeds failed", failed, seeds)
			}
			return nil
		},
	}
	cluster.register(cmd)
	cmd.Flags().Uint64Var(&first, "first", 1, "first seed")
	cmd.Flags().IntVar(&seeds, "seeds", 1000, "number of seeds")
	cmd.Flags().IntVar(&parallel, "parallel", runtime.NumCPU(), "simulations to run at once")
	return cmd
}
