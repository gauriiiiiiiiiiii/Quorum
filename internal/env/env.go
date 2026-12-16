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

// Buggify reports whether the code should take an unusual but legal path at
// the named site. Only the simulator ever says yes. A nil Buggify says no.
type Buggify func(site string) bool

// At reports whether the named site is active this time.
func (b Buggify) At(site string) bool { return b != nil && b(site) }

// Disk stores a node's files. It has no error results: a node that cannot
// trust its disk must not take part in consensus, so implementations stop the
// node instead of returning a write error.
type Disk interface {
	// Read returns a file's contents, or nil if it does not exist.
	Read(file string) []byte
	// Append adds to the end of a file. It is durable only after Sync.
	Append(file string, data []byte)
	// Replace swaps in new contents atomically: after a crash the file is
	// either the old or the new version, never a mix. Like Append, it is
	// certain to have happened only after Sync.
	Replace(file string, data []byte)
	// Sync makes all earlier calls durable. The owner learns that it finished
	// through driver.SyncDone, which may be much later.
	Sync()
}
