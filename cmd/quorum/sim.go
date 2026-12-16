package main

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/gauriiiiiiiiiiii/quorum/internal/sim"
)

func newSimCommand() *cobra.Command {
	var cluster clusterFlags
	var seed uint64
	var trace bool
	var steps int
	var replay string
	cmd := &cobra.Command{
		Use:   "sim",
		Short: "Run one seed, or a saved run, optionally with a readable trace",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var plan sim.Plan
			if replay != "" {
				saved, err := loadReproduction(replay)
				if err != nil {
					return err
				}
				seed, cluster.bug, plan = saved.Seed, saved.Bug, saved.Plan
			}
			opts, err := cluster.options()
			if err != nil {
				return err
			}
			if replay == "" {
				plan = sim.GeneratePlan(seed, cluster.nodes)
			}
			if steps < 0 {
				return fmt.Errorf("--steps must not be negative")
			}
			opts.Trace, opts.Steps = trace, steps
			res := sim.Run(seed, plan, opts)
			out := cmd.OutOrStdout()
			for _, line := range res.Trace {
				fmt.Fprintln(out, line)
			}
			verdict := "PASS"
			switch {
			case res.Violation != nil:
				verdict = "FAIL"
			case res.Cut:
				verdict = "STOPPED"
			}
			fmt.Fprintf(out, "%s seed %d: %d nodes, %d events, %d client operations, stopped at %v\ntrace hash %s\n",
				verdict, seed, res.Nodes, res.Events, res.Ops, res.At, res.Hash)
			if res.Violation != nil {
				fmt.Fprintln(out, res.Violation)
				return fmt.Errorf("seed %d failed", seed)
			}
			return nil
		},
	}
	cluster.register(cmd)
	cmd.Flags().Uint64Var(&seed, "seed", 0, "seed to run")
	cmd.Flags().StringVar(&replay, "replay", "", "run a file saved by quorum shrink --out")
	cmd.Flags().BoolVar(&trace, "trace", false, "print every event")
	cmd.Flags().IntVar(&steps, "steps", 0, "stop after this many events, without the checks made at the end")
	cmd.MarkFlagsOneRequired("seed", "replay")
	for _, flag := range []string{"seed", "nodes", "bug"} {
		cmd.MarkFlagsMutuallyExclusive("replay", flag)
	}
	return cmd
}
