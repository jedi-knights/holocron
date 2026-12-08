package events

import (
	"sync"
	"time"
)

// ActivityTracker accumulates per-topic produce/consume counts and
// byte counts. Publishers (broker.Publish) and consumers
// (broker.Read) increment on their hot path; a background emitter
// calls SnapshotAndReset on a tick to roll the counts into
// topic.activity events for the lifecycle-event bus.
//
// Per-record events would drown any realistic watcher. Aggregating
// by time window produces one event per active topic per tick, and
// topics with zero traffic in a window emit nothing.
//
// Zero value is ready — a nil *ActivityTracker is also safe: every
// method is a no-op on a nil receiver so publishers can call
// unconditionally.
type ActivityTracker struct {
	mu     sync.Mutex
	topics map[string]*activityBucket
}

// activityBucket is one topic's accumulator between ticks.
type activityBucket struct {
	recordsProduced int64
	recordsConsumed int64
	bytesProduced   int64
	bytesConsumed   int64
}

// ActivitySample is one topic's activity during one window.
// Emitted by SnapshotAndReset — topics with zero activity in the
// window are omitted so the caller doesn't emit noise.
type ActivitySample struct {
	Topic           string
	RecordsProduced int64
	RecordsConsumed int64
	BytesProduced   int64
	BytesConsumed   int64
}

// NewActivityTracker returns a fresh tracker. Zero value also
// works; NewActivityTracker exists for symmetry.
func NewActivityTracker() *ActivityTracker { return &ActivityTracker{} }

// IncProduce records one produced record of the given byte size on
// topic.
func (t *ActivityTracker) IncProduce(topic string, bytes int64) {
	if t == nil || topic == "" {
		return
	}
	t.mu.Lock()
	b := t.bucket(topic)
	b.recordsProduced++
	b.bytesProduced += bytes
	t.mu.Unlock()
}

// IncConsume records a fetch of count records totaling bytes on
// topic.
func (t *ActivityTracker) IncConsume(topic string, count int, bytes int64) {
	if t == nil || topic == "" || count <= 0 {
		return
	}
	t.mu.Lock()
	b := t.bucket(topic)
	b.recordsConsumed += int64(count)
	b.bytesConsumed += bytes
	t.mu.Unlock()
}

// SnapshotAndReset returns one ActivitySample per topic with
// non-zero counters, then zeros the counters for the next window.
// Topics with zero activity are omitted so the caller emits
// nothing for quiet topics.
func (t *ActivityTracker) SnapshotAndReset() []ActivitySample {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.topics) == 0 {
		return nil
	}
	out := make([]ActivitySample, 0, len(t.topics))
	for name, b := range t.topics {
		if b.recordsProduced == 0 && b.recordsConsumed == 0 {
			continue
		}
		out = append(out, ActivitySample{
			Topic:           name,
			RecordsProduced: b.recordsProduced,
			RecordsConsumed: b.recordsConsumed,
			BytesProduced:   b.bytesProduced,
			BytesConsumed:   b.bytesConsumed,
		})
		// Reset the counters in place; keep the bucket allocated
		// so subsequent IncX calls don't re-hit the map allocation
		// path.
		b.recordsProduced = 0
		b.recordsConsumed = 0
		b.bytesProduced = 0
		b.bytesConsumed = 0
	}
	return out
}

func (t *ActivityTracker) bucket(topic string) *activityBucket {
	if t.topics == nil {
		t.topics = make(map[string]*activityBucket)
	}
	b, ok := t.topics[topic]
	if !ok {
		b = &activityBucket{}
		t.topics[topic] = b
	}
	return b
}

// DefaultActivityInterval is how often the broker's background
// emitter ticks. One second is tight enough that `watch` feels
// live; relaxing to 2–5 s cuts /events volume on busy brokers.
const DefaultActivityInterval = time.Second
