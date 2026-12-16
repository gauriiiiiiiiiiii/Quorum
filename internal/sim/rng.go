package sim

import (
	"hash/fnv"
	"math/rand/v2"
)

// stream returns the random stream with the given name. Each component draws
// from its own stream, so an extra draw in one does not disturb the others.
// Streams are derived by name, not by creation order, so adding a component
// later does not change what old seeds do.
func stream(seed uint64, name string) *rand.Rand {
	h := fnv.New64a()
	h.Write([]byte(name))
	return rand.New(rand.NewPCG(seed, h.Sum64()))
}

// between returns a uniform time in [lo, hi].
func between(r *rand.Rand, lo, hi Time) Time {
	return lo + Time(r.Int64N(int64(hi-lo)+1))
}
