package sim

import "fmt"

// Time is virtual time in microseconds since the start of a run.
type Time int64

const (
	Millisecond Time = 1000
	Second           = 1000 * Millisecond
)

func (t Time) String() string {
	return fmt.Sprintf("%d.%06ds", t/Second, t%Second)
}

// Seconds returns t as a floating-point number of seconds.
func (t Time) Seconds() float64 { return float64(t) / float64(Second) }
