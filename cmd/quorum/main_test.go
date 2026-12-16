package main

import (
	"bytes"
	"strings"
	"testing"
)

func run(args ...string) (string, error) {
	cmd := newRootCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}

func TestSimPassingSeed(t *testing.T) {
	out, err := run("sim", "--seed", "1")
	if err != nil || !strings.Contains(out, "PASS") {
		t.Fatalf("err %v, output:\n%s", err, out)
	}
	if strings.Contains(out, "election timeout") {
		t.Error("printed a trace without --trace")
	}
}

// Finds a failing seed with sweep, then replays it with sim.
func TestSweepThenReplay(t *testing.T) {
	out, err := run("sweep", "--seeds", "50", "--bug", "reset-vote-same-term")
	if err == nil {
		t.Fatalf("sweep with failing seeds returned no error:\n%s", out)
	}
	_, after, found := strings.Cut(out, "replay: quorum ")
	if !found {
		t.Fatalf("no replay command in output:\n%s", out)
	}
	replay, _, _ := strings.Cut(after, "\n")
	out, err = run(strings.Fields(replay)...)
	if err == nil || !strings.Contains(out, "FAIL") || !strings.Contains(out, "one-vote-per-term") {
		t.Fatalf("replay %q: err %v, output:\n%s", replay, err, out)
	}
	if !strings.Contains(out, "election timeout") {
		t.Error("replay printed no trace")
	}
}

func TestSweepPassing(t *testing.T) {
	out, err := run("sweep", "--seeds", "20", "--nodes", "5")
	if err != nil || !strings.Contains(out, "20 seeds, 0 failed") {
		t.Fatalf("err %v, output:\n%s", err, out)
	}
}

func TestBadFlagsAreRejected(t *testing.T) {
	for _, args := range [][]string{
		{"sim", "--seed", "1", "--nodes", "4"},
		{"sim"},
		{"sweep", "--bug", "no-such-bug"},
		{"sweep", "--seeds", "0"},
		{"sweep", "--parallel", "0"},
	} {
		if out, err := run(args...); err == nil {
			t.Errorf("%v was accepted:\n%s", args, out)
		}
	}
}
