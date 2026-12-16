package main

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/gauriiiiiiiiiiii/quorum/internal/shrink"
	"github.com/gauriiiiiiiiiiii/quorum/internal/sim"
)

// reproduction is a saved failing run. A shrunk plan no longer follows from its
// seed alone, so it has to be stored.
type reproduction struct {
	Seed uint64
	Bug  string `json:",omitempty"`
	Plan sim.Plan
}

func (r reproduction) save(path string) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

func loadReproduction(path string) (reproduction, error) {
	var r reproduction
	b, err := os.ReadFile(path)
	if err != nil {
		return r, err
	}
	if err := json.Unmarshal(b, &r); err != nil {
		return r, fmt.Errorf("%s: %w", path, err)
	}
	if err := r.Plan.Validate(); err != nil {
		return r, fmt.Errorf("%s is not a valid run: %w", path, err)
	}
	return r, nil
}

func newShrinkCommand() *cobra.Command {
	var cluster clusterFlags
	var seed uint64
	var trace bool
	var out string
	cmd := &cobra.Command{
		Use:   "shrink",
		Short: "Cut a failing run down to the faults and operations that matter",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			opts, err := cluster.options()
			if err != nil {
				return err
			}
			res, err := shrink.Shrink(seed, sim.GeneratePlan(seed, cluster.nodes), opts)
			if err != nil {
				return err
			}
			w := cmd.OutOrStdout()
			opts.Trace = true
			before := sim.Run(seed, sim.GeneratePlan(seed, cluster.nodes), opts)
			after := sim.Run(seed, res.Plan, opts)
			if trace {
				for _, line := range after.Trace {
					fmt.Fprintln(w, line)
				}
			}
			fmt.Fprintf(w, "%v\n\n%-28s %8s %8s\n", after.Violation, "", "before", "after")
			for _, row := range []struct {
				name          string
				before, after int
			}{
				{"faults + client operations", res.ItemsBefore, res.ItemsAfter},
				{"events until failure", before.Events, after.Events},
				{"trace lines", len(before.Trace), len(after.Trace)},
			} {
				fmt.Fprintf(w, "%-28s %8d %8d\n", row.name, row.before, row.after)
			}
			fmt.Fprintf(w, "\nWhat is left (%d simulations to find it):\n", res.Runs)
			for _, f := range res.Plan.Faults {
				fmt.Fprintf(w, "  %v to %v  %v\n", f.From, f.Until, f)
			}
			for c, ops := range res.Plan.Clients {
				for _, op := range ops {
					fmt.Fprintf(w, "  %v  c%d %v %s %s\n", op.At, c+1, op.Command.Op, op.Command.Key, op.Command.Value)
				}
			}
			if out == "" {
				return nil
			}
			if err := (reproduction{Seed: seed, Bug: cluster.bug, Plan: res.Plan}).save(out); err != nil {
				return err
			}
			fmt.Fprintf(w, "\nreplay: quorum sim --replay %s --trace\n", out)
			return nil
		},
	}
	cluster.register(cmd)
	cmd.Flags().Uint64Var(&seed, "seed", 0, "failing seed")
	cmd.Flags().BoolVar(&trace, "trace", false, "print every event of the shrunk run")
	cmd.Flags().StringVar(&out, "out", "", "save the shrunk run to this file")
	if err := cmd.MarkFlagRequired("seed"); err != nil {
		panic(err)
	}
	return cmd
}
