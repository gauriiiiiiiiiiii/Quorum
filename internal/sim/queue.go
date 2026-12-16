package sim

import (
	"container/heap"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

type eventKind uint8

const (
	evTick eventKind = iota + 1
	evDeliver
	evFaultStart
	evFaultEnd
)

type event struct {
	at    Time
	seq   uint64 // set by push
	kind  eventKind
	node  raft.NodeID  // evTick, evDeliver: the node that handles it
	msg   raft.Message // evDeliver
	fault int          // evFaultStart, evFaultEnd: index into Plan.Faults
}

// eventQueue pops events by time. Events at the same time pop in the order
// they were pushed, so the order is total and nothing is left to chance.
type eventQueue struct {
	events  eventHeap
	nextSeq uint64
}

func (q *eventQueue) push(e event) {
	e.seq = q.nextSeq
	q.nextSeq++
	heap.Push(&q.events, e)
}

func (q *eventQueue) pop() event { return heap.Pop(&q.events).(event) }
func (q *eventQueue) len() int   { return len(q.events) }

// eventHeap implements heap.Interface.
type eventHeap []event

func (h eventHeap) Len() int      { return len(h) }
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h *eventHeap) Push(x any) { *h = append(*h, x.(event)) }
func (h *eventHeap) Pop() any {
	last := len(*h) - 1
	e := (*h)[last]
	*h = (*h)[:last]
	return e
}
