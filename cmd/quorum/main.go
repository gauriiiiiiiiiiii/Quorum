// Command quorum runs a replicated key-value store, and simulations of it.
package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/gauriiiiiiiiiiii/quorum/internal/bugs"
	"github.com/gauriiiiiiiiiiii/quorum/internal/sim"
)

func main() {
	if err := newRootCommand().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func newRootCommand() *cobra.Command {
	root := &cobra.Command{
		Use:           "quorum",
		Short:         "A replicated key-value store whose failures replay from one seed",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(newSimCommand(), newSweepCommand(), newShrinkCommand(),
		newNodeCommand(), newHealthCommand(), newBenchCommand())
	return root
}

// clusterFlags are shared by every command that simulates.
type clusterFlags struct {
	nodes int
	bug   string
}

func (f *clusterFlags) register(cmd *cobra.Command) {
	cmd.Flags().IntVar(&f.nodes, "nodes", 0, "cluster size, 3 or 5 (default: chosen by the seed)")
	cmd.Flags().StringVar(&f.bug, "bug", "", fmt.Sprintf("plant a bug, one of %v", bugs.Names()))
}

func (f *clusterFlags) options() (sim.Options, error) {
	if f.nodes != 0 && f.nodes != 3 && f.nodes != 5 {
		return sim.Options{}, fmt.Errorf("--nodes must be 3 or 5, got %d", f.nodes)
	}
	flags, err := bugs.Parse(f.bug)
	return sim.Options{Bugs: flags}, err
}

// replayCommand returns the arguments that rerun one seed with a trace.
func (f *clusterFlags) replayCommand(seed uint64) string {
	s := fmt.Sprintf("quorum sim --seed %d --trace", seed)
	if f.nodes != 0 {
		s += fmt.Sprintf(" --nodes %d", f.nodes)
	}
	if f.bug != "" {
		s += " --bug " + f.bug
	}
	return s
}
