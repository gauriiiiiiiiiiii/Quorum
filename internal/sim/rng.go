package sim

import (
	"hash/fnv"
	"math/rand/v2"
)

func hashName(name string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(name))
	return h.Sum64()
}

// stream returns the random stream with the given name. It is used to generate
// plans. Streams are derived by name, not by creation order, so adding one
// later does not change what old seeds do.
func stream(seed uint64, name string) *rand.Rand {
	return rand.New(rand.NewPCG(seed, hashName(name)))
}

// dice gives one component its random choices while a run executes. A choice
// depends on the seed, the component and the current virtual time, but not on
// how many choices came before. So when the shrinker removes an event, whatever
// happens later at an unchanged time still gets the same luck. With ordinary
// streams, one message less would change the fate of every message after it.
type dice struct {
	key  uint64
	now  *Time
	pcg  *rand.PCG
	rand *rand.Rand

	last  Time   // time of the latest roll
	count uint64 // rolls at that time
}

func newDice(seed uint64, name string, now *Time) *dice {
	pcg := rand.NewPCG(0, 0)
	return &dice{key: stream(seed, name).Uint64(), now: now, pcg: pcg, rand: rand.New(pcg)}
}

// roll returns a source for one decision. It is valid until the next roll.
func (d *dice) roll() *rand.Rand {
	if *d.now != d.last {
		d.last, d.count = *d.now, 0
	}
	d.pcg.Seed(d.key+d.count, uint64(*d.now))
	d.count++
	return d.rand
}

// IntN makes dice an env.Rand.
func (d *dice) IntN(n int) int { return d.roll().IntN(n) }

// between returns a uniform time in [lo, hi].
func between(r *rand.Rand, lo, hi Time) Time {
	return lo + Time(r.Int64N(int64(hi-lo)+1))
}
