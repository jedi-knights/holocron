package queue

import (
	"container/heap"
	"time"

	"github.com/jedi-knights/holocron/proto"
)

// delayedRec is a record whose delivery is deferred until visibleAt.
// It carries the cumulative delivery count so a delayed record that
// arrived via a future redelivery path keeps its history.
type delayedRec struct {
	record     proto.Record
	deliveries int32
	// group is the message group the record belongs to, or "" for
	// an ungrouped record. Preserved across the delay window so a
	// deferred grouped record joins its group's backlog (and its
	// affinity constraint) at promotion rather than bypassing it.
	group     string
	visibleAt time.Time
	// seq breaks ties between records sharing a visibleAt instant so
	// promotion order is publish order within the same millisecond,
	// rather than whatever order the heap happens to produce.
	seq uint64
}

// delayedHeap is a min-heap of delayedRec ordered by visibleAt, with
// publish sequence as the tiebreaker.
//
// A heap (rather than scanning the pending slice) is what keeps a
// delayed record from head-of-line blocking the queue: Consume pays
// O(1) to learn nothing is due and O(log n) per promotion, instead of
// O(n) scanning past deferred records on every call.
type delayedHeap []delayedRec

func (h delayedHeap) Len() int { return len(h) }

func (h delayedHeap) Less(i, j int) bool {
	if h[i].visibleAt.Equal(h[j].visibleAt) {
		return h[i].seq < h[j].seq
	}
	return h[i].visibleAt.Before(h[j].visibleAt)
}

func (h delayedHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *delayedHeap) Push(x any) { *h = append(*h, x.(delayedRec)) }

func (h *delayedHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	// Drop the slot's reference so the record's backing arrays are
	// collectable once the caller is done with the returned copy.
	old[n-1] = delayedRec{}
	*h = old[:n-1]
	return item
}

// dueBefore reports whether the earliest deferred record is visible at
// or before now. O(1) — this is the fast path Consume takes on every
// call for a queue with no delayed records.
func (h delayedHeap) dueBefore(now time.Time) bool {
	return len(h) > 0 && !h[0].visibleAt.After(now)
}

// promoteDueLocked moves every deferred record whose visibleAt has
// arrived onto the queue's pending FIFO, in visibility order. Returns
// the number promoted.
//
// Caller holds the Manager's mutex. The loop is bounded by the heap's
// length and strictly shrinks it each iteration, so it terminates.
func promoteDueLocked(q *queueState, now time.Time) int {
	promoted := 0
	for q.delayed.dueBefore(now) {
		dr := heap.Pop(&q.delayed).(delayedRec)
		q.enqueueLocked(pendingRec{
			record:     dr.record,
			deliveries: dr.deliveries,
			group:      dr.group,
		})
		promoted++
	}
	return promoted
}
