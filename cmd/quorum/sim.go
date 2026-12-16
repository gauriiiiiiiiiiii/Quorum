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
	cmd := &cobra.Command{
		Use:   "sim",
		Short: "Run one seed, optionally with a readable trace",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			opts, err := cluster.options()
			if err != nil {
				return err
			}
			opts.Trace = trace
			res := sim.RunSeed(seed, cluster.nodes, opts)
			out := cmd.OutOrStdout()
			for _, line := range res.Trace {
				fmt.Fprintln(out, line)
			}
			verdict := "PASS"
			if res.Violation != nil {
				verdict = "FAIL"
			}
			fmt.Fprintf(out, "%s seed %d: %d nodes, %d events, stopped at %v\ntrace hash %s\n",
				verdict, seed, res.Nodes, res.Events, res.At, res.Hash)
			if res.Violation != nil {
				fmt.Fprintln(out, res.Violation)
				return fmt.Errorf("seed %d failed", seed)
			}
			return nil
		},
	}
	cluster.register(cmd)
	cmd.Flags().Uint64Var(&seed, "seed", 0, "seed to run")
	cmd.Flags().BoolVar(&trace, "trace", false, "print every event")
	if err := cmd.MarkFlagRequired("seed"); err != nil {
		panic(err)
	}
	return cmd
}
