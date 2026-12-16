package main

import (
	"bytes"
	"os"
	"path/filepath"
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
	if strings.Contains(out, "follower->candidate") {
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
	if !strings.Contains(out, "follower->candidate") {
		t.Error("replay printed no trace")
	}
}

func TestShrinkThenReplayFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "small.json")
	out, err := run("shrink", "--seed", "3", "--bug", "skip-prev-term-check", "--out", file)
	if err != nil || !strings.Contains(out, "events until failure") {
		t.Fatalf("err %v, output:\n%s", err, out)
	}
	violation, _, _ := strings.Cut(out, "\n")
	out, err = run("sim", "--replay", file)
	if err == nil || !strings.Contains(out, violation) {
		t.Errorf("replay: err %v, want %q in output:\n%s", err, violation, out)
	}
	if _, err := run("shrink", "--seed", "1"); err == nil {
		t.Error("shrinking a passing seed should be an error")
	}
}

// People edit saved runs by hand to try things out.
func TestBadReplayFilesAreRejected(t *testing.T) {
	const good = `"Nodes":3,"End":20000,"MinDelay":1,"MaxDelay":2,"MinSync":1,"MaxSync":2`
	replay := func(content string) (string, error) {
		file := filepath.Join(t.TempDir(), "run.json")
		if err := os.WriteFile(file, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		return run("sim", "--replay", file)
	}
	for _, content := range []string{
		`{}`,
		`{"Plan":{"Nodes":3,"End":20000,"MinDelay":5,"MaxDelay":1}}`,
		`{"Plan":{` + good + `,"Faults":[{"Kind":"crash","From":1,"Until":10,"Node":9}]}}`,
		`{"Plan":{` + good + `,"Faults":[{"Kind":"crash","From":10,"Until":1}]}}`,
		`{"Plan":{` + good + `,"Faults":[{"From":1,"Until":10}]}}`,
		`{"Plan":{` + good + `,"MaxEntries":-1}}`,
		`{"Plan":{` + good + `,"Clients":[[{"At":1,"Command":{"Key":"k"}}]]}}`,
	} {
		out, err := replay(content)
		if err == nil || !strings.Contains(err.Error(), "not a valid run") {
			t.Errorf("%s: err %v, output:\n%s", content, err, out)
		}
	}
	if out, _ := replay(`{"Plan":{` + good + `}}`); !strings.Contains(out, "3 nodes") {
		t.Errorf("a valid file did not run:\n%s", out)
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

func TestParsePeers(t *testing.T) {
	peers, err := parsePeers([]string{"1=a:1", "2=b:2"})
	if err != nil || len(peers) != 2 || peers[2] != "b:2" {
		t.Errorf("got %v, %v", peers, err)
	}
	for _, bad := range []string{"a:1", "0=a:1", "x=a:1", "1="} {
		if _, err := parsePeers([]string{bad}); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
	if _, err := parsePeers([]string{"1=a:1", "1=b:1"}); err == nil {
		t.Error("a node listed twice was accepted")
	}
}

func TestBench(t *testing.T) {
	out, err := run("bench", "--duration", "500ms", "--clients", "4", "--failovers", "1")
	if err != nil || !strings.Contains(out, "ops/s") || !strings.Contains(out, "failover") {
		t.Errorf("err %v, output:\n%s", err, out)
	}
}

func TestSimStopsAfterSteps(t *testing.T) {
	out, err := run("sim", "--seed", "1", "--steps", "500")
	if err != nil {
		t.Fatal(err)
	}
	// A run that was cut short has not passed: the final checks never ran.
	if !strings.Contains(out, "STOPPED seed 1") || !strings.Contains(out, " 500 events") {
		t.Errorf("unexpected output:\n%s", out)
	}
}

// docs/examples/stale-read.md walks through this run. If it stops failing, because the
// simulator or the nodes behave differently now, shrink a new one.
func TestStaleReadExample(t *testing.T) {
	out, err := run("sim", "--replay", filepath.Join("..", "..", "docs", "examples", "stale-read.json"))
	if err == nil || !strings.Contains(out, `linearizability: no order of the 2 operations on key "k1"`) {
		t.Errorf("err %v, output:\n%s", err, out)
	}
}
