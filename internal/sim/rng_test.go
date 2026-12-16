package sim

import "testing"

func draw(seed uint64, name string) [3]uint64 {
	r := stream(seed, name)
	return [3]uint64{r.Uint64(), r.Uint64(), r.Uint64()}
}

func TestStreamsDependOnSeedAndName(t *testing.T) {
	base := draw(1, "net/1>2")
	if base != draw(1, "net/1>2") {
		t.Error("same seed and name gave different numbers")
	}
	if base == draw(2, "net/1>2") {
		t.Error("different seeds gave the same numbers")
	}
	if base == draw(1, "net/2>1") {
		t.Error("different names gave the same numbers")
	}
}
