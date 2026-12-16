package sim

import (
	"math/rand/v2"
	"testing"
)

func TestQueuePopsByTimeThenInsertionOrder(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	var q eventQueue
	for range 1000 {
		q.push(event{at: Time(r.IntN(20))}) // many ties
	}
	last := q.pop()
	for q.len() > 0 {
		e := q.pop()
		if e.at < last.at || (e.at == last.at && e.seq < last.seq) {
			t.Fatalf("popped (%d, %d) after (%d, %d)", e.at, e.seq, last.at, last.seq)
		}
		last = e
	}
}
