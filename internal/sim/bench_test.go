package sim

import "testing"

func BenchmarkRunSeed(b *testing.B) {
	for i := range b.N {
		RunSeed(uint64(i+1), 0, Options{})
	}
}
