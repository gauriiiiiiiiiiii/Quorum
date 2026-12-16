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

func TestDiceDependOnTimeNotHistory(t *testing.T) {
	var now Time
	a, b := newDice(1, "x", &now), newDice(1, "x", &now)
	for now = 1; now < 100; now++ {
		a.IntN(1000) // b does not roll at these times
	}
	now = 500
	first := a.roll().Uint64()
	if first != b.roll().Uint64() {
		t.Error("earlier rolls changed a later one")
	}
	if first == a.roll().Uint64() {
		t.Error("two rolls at the same time are equal")
	}
	if other := newDice(1, "y", &now); other.roll().Uint64() == first {
		t.Error("two components rolled the same")
	}
}

func TestDiceAreFair(t *testing.T) {
	var now Time
	d := newDice(1, "x", &now)
	counts := make([]int, 10)
	for now = 0; now < 100_000; now += 10 {
		counts[d.IntN(10)]++
	}
	for face, count := range counts {
		if count < 850 || count > 1150 {
			t.Errorf("face %d came up %d times in 10000, want about 1000", face, count)
		}
	}
}
