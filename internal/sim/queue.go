package sim

import (
	"container/heap"

	"github.com/gauriiiiiiiiiiii/quorum/internal/driver"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

type eventKind uint8

const (
	evFaultStart eventKind = iota + 1
	evFaultEnd
	evCrash         // node
	evRestart       // node
	evTick          // node
	evSyncDone      // node
	evMessage       // node gets message
	evRequest       // node gets request
	evReply         // client gets reply
	evClientNext    // client starts its next operation
	evClientRetry   // client sends again after a refusal
	evClientTimeout // client gives up on an attempt
)

// event is one thing that will happen. Each kind uses only some fields.
type event struct {
	at   Time
	seq  uint64 // set by push
	kind eventKind

	fault  int         // index into Plan.Faults
	node   raft.NodeID // the node it happens to
	boot   uint64      // ignored if the node restarted since; not for messages and requests
	client uint64

	message raft.Message
	request driver.Request
	from    raft.NodeID // evReply: the node that answered
	reply   driver.Reply
	attempt uint64 // evClientRetry, evClientTimeout: request ID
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
	heap.Push(&q.events, &e)
}

func (q *eventQueue) pop() event { return *heap.Pop(&q.events).(*event) }
func (q *eventQueue) len() int   { return len(q.events) }

// eventHeap implements heap.Interface.
type eventHeap []*event

func (h eventHeap) Len() int      { return len(h) }
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h *eventHeap) Push(x any) { *h = append(*h, x.(*event)) }
func (h *eventHeap) Pop() any {
	last := len(*h) - 1
	e := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return e
}
