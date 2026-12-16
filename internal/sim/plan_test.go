package sim

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

func TestGeneratePlanIsAFunctionOfTheSeed(t *testing.T) {
	if a, b := GeneratePlan(7, 0), GeneratePlan(7, 0); !reflect.DeepEqual(a, b) {
		t.Errorf("same seed, different plans:\n%+v\n%+v", a, b)
	}
	if a, b := GeneratePlan(7, 0), GeneratePlan(8, 0); reflect.DeepEqual(a, b) {
		t.Error("seeds 7 and 8 gave the same plan")
	}
}

func TestGeneratedPlansAreValidAndVaried(t *testing.T) {
	sizes := map[int]int{}
	kinds := map[FaultKind]int{}
	for seed := uint64(1); seed <= 500; seed++ {
		p := GeneratePlan(seed, 0)
		sizes[p.Nodes]++
		if err := p.Validate(); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		if p.MinDelay <= 0 || p.MaxDelay < p.MinDelay {
			t.Fatalf("seed %d: bad delays %v..%v", seed, p.MinDelay, p.MaxDelay)
		}
		for _, f := range p.Faults {
			kinds[f.Kind]++
			if f.From < 0 || f.Until <= f.From || f.Until > p.CalmAt {
				t.Fatalf("seed %d: fault %+v does not end before the calm at %v", seed, f, p.CalmAt)
			}
			if f.Kind == Partition && (len(f.Side) == 0 || len(f.Side) == p.Nodes) {
				t.Fatalf("seed %d: partition with an empty side: %+v", seed, f)
			}
			if f.Percent < 0 || f.Percent > 100 || f.Node > raft.NodeID(p.Nodes) {
				t.Fatalf("seed %d: bad fault: %+v", seed, f)
			}
		}
		if len(p.Clients) == 0 {
			t.Fatalf("seed %d: no clients", seed)
		}
	}
	if len(sizes) != 2 || sizes[3] == 0 || sizes[5] == 0 {
		t.Errorf("cluster sizes %v, want a mix of 3 and 5", sizes)
	}
	for kind := Partition; kind <= LeaderChurn; kind++ {
		if kinds[kind] == 0 {
			t.Errorf("no %v fault in 500 plans", kind)
		}
	}
}

func TestPlanSurvivesJSON(t *testing.T) {
	want := GeneratePlan(11, 0)
	b, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	var got Plan
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if Run(11, got, Options{}).Hash != Run(11, want, Options{}).Hash {
		t.Error("a saved plan runs differently")
	}
}

func TestGeneratePlanHonoursRequestedSize(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		if got := GeneratePlan(seed, 5).Nodes; got != 5 {
			t.Fatalf("seed %d: %d nodes, want 5", seed, got)
		}
	}
}
