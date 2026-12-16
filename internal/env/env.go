// Package env holds the interfaces that separate Quorum's deterministic code
// from the outside world. The simulator and real mode supply different
// implementations.
package env

// Rand is the only source of randomness the deterministic packages may use.
// *math/rand/v2.Rand satisfies it.
type Rand interface {
	// IntN returns a uniform integer in [0, n).
	IntN(n int) int
}
