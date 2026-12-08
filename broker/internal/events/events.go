// Package events exposes the broker's in-process lifecycle event bus:
// a small fan-out that lets HTTP / CLI watchers observe topic
// create / update / delete without polling topic-list.
//
// Design:
//
//   - Publishers (broker core, cluster FSM) call Publish inline on
//     the success path of each state change. Publish is
//     non-blocking: a slow subscriber drops events rather than
//     blocking the producer. This matches how metrics work —
//     observability must not stall the hot path.
//   - Subscribers register through Subscribe and receive a
//     buffered channel plus an unsubscribe closure. On unsubscribe
//     the channel is closed; the subscriber drains and returns.
//   - The bus itself has no close method; it lives for the
//     broker's lifetime. Subscribers manage their own lifecycle
//     (HTTP request context, CLI run).
package events

import (
	"sync"
	"sync/atomic"
	"time"
)

// Kind enumerates the lifecycle event types. A new Kind is an
// additive change — operators can filter by exact string so
// renaming is a breaking change for consumers.
type Kind string

const (
	// KindTopicCreated fires once per successful CreateTopic.
	KindTopicCreated Kind = "topic.created"
	// KindTopicUpdated fires once per successful UpdateTopicConfig
	// (retention / segment-size change).
	KindTopicUpdated Kind = "topic.updated"
	// KindTopicDeleted fires once per successful DeleteTopic.
	KindTopicDeleted Kind = "topic.deleted"
	// KindTopicActivity fires on the broker's background tick
	// (default DefaultActivityInterval), once per topic that saw
	// any produce or consume activity in the window. Payload
	// includes produced/consumed record and byte counts plus the
	// window width in milliseconds. Topics with zero activity
	// emit nothing so the stream stays quiet when the broker is
	// quiet.
	KindTopicActivity Kind = "topic.activity"
)

// AllKinds lists every Kind the broker publishes. Code that validates
// a user-supplied kind filter ranges over this instead of hardcoding
// the set, so an unknown kind can be rejected with a list of the real
// ones rather than silently matching nothing.
//
// A Kind added to the block above but not here becomes unfilterable.
// TestAllKindsCoversEveryConstant parses this file and fails if the two
// drift, so the sync is enforced rather than merely requested.
var AllKinds = []Kind{
	KindTopicCreated,
	KindTopicUpdated,
	KindTopicDeleted,
	KindTopicActivity,
}

// Event is one lifecycle fact. Timestamp is UTC. Kind-specific
// fields are optional and `omitempty` — the JSON a watcher sees
// contains only the fields relevant to that kind.
type Event struct {
	Kind      Kind      `json:"kind"`
	Topic     string    `json:"topic"`
	Timestamp time.Time `json:"at"`

	// PartitionCount is set on KindTopicCreated.
	PartitionCount int32 `json:"partitions,omitempty"`

	// RetentionMs is set on KindTopicCreated and KindTopicUpdated
	// when the value is non-zero.
	RetentionMs int64 `json:"retention_ms,omitempty"`

	// SegmentBytes is set on KindTopicCreated and KindTopicUpdated
	// when the value is non-zero.
	SegmentBytes int64 `json:"segment_bytes,omitempty"`

	// Account is the owning tenant account, empty for anonymous.
	Account string `json:"account,omitempty"`

	// WindowMs is the width of the aggregation window in
	// milliseconds, set only on KindTopicActivity.
	WindowMs int64 `json:"window_ms,omitempty"`

	// RecordsProduced / RecordsConsumed count observed Publish and
	// Fetch activity during the window. Set only on
	// KindTopicActivity.
	RecordsProduced int64 `json:"records_produced,omitempty"`
	RecordsConsumed int64 `json:"records_consumed,omitempty"`

	// BytesProduced / BytesConsumed sum record-value byte sizes in
	// the window. Set only on KindTopicActivity.
	BytesProduced int64 `json:"bytes_produced,omitempty"`
	BytesConsumed int64 `json:"bytes_consumed,omitempty"`
}

// subscriberBuffer is the per-subscriber channel capacity. A slow
// subscriber loses events beyond this before the publisher gives
// up and drops; 64 fits bursts of a few dozen topic ops without
// stalling.
const subscriberBuffer = 64

// Bus is the fan-out point. Zero value is ready — nil receiver
// methods on *Bus are no-ops so callers can hold *Bus without
// checking everywhere.
//
// Concurrency: an RWMutex protects the subscribers map. Publish
// holds the read lock across its fan-out, which is safe to do
// concurrently with other Publish calls because each per-subscriber
// send uses a non-blocking select (send OR drop). Subscribe and
// unsubscribe take the write lock, so the unsubscribe-while-
// publishing race (send-on-closed-channel) is impossible: Publish's
// read lock blocks unsubscribe's channel close until fan-out
// completes.
type Bus struct {
	mu          sync.RWMutex
	subscribers map[int64]chan Event
	nextID      atomic.Int64

	// droppedEvents counts the number of events dropped because a
	// subscriber's buffer was full. Exposed via DroppedEvents for
	// operators who want to know whether the stream is dropping.
	droppedEvents atomic.Int64
}

// NewBus returns a fresh Bus. The zero value also works; NewBus
// exists for symmetry with other broker constructors.
func NewBus() *Bus { return &Bus{} }

// Publish delivers ev to every current subscriber without blocking.
// A subscriber whose buffer is full loses the event and
// DroppedEvents is incremented. Nil receiver is a no-op so hot
// paths can call Publish on an unwired bus without guarding.
func (b *Bus) Publish(ev Event) {
	if b == nil {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	// Hold the read lock through fan-out so unsubscribe can't close
	// a channel we're about to send on. Each send is non-blocking
	// via the select-default pattern, so the critical section is
	// O(subscribers) channel ops with no blocking I/O.
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, c := range b.subscribers {
		select {
		case c <- ev:
		default:
			b.droppedEvents.Add(1)
		}
	}
}

// Subscribe registers a new subscriber and returns its channel and
// an unsubscribe closure. The closure removes the subscription and
// closes the channel; the caller's receive loop terminates on the
// resulting zero-value receive.
//
// Nil receiver returns a nil channel and a no-op closer so callers
// can treat an unwired bus the same as an empty one.
func (b *Bus) Subscribe() (<-chan Event, func()) {
	if b == nil {
		return nil, func() {}
	}
	id := b.nextID.Add(1)
	ch := make(chan Event, subscriberBuffer)
	b.mu.Lock()
	if b.subscribers == nil {
		b.subscribers = make(map[int64]chan Event)
	}
	b.subscribers[id] = ch
	b.mu.Unlock()

	unsubscribe := func() {
		b.mu.Lock()
		c, ok := b.subscribers[id]
		if ok {
			delete(b.subscribers, id)
			close(c)
		}
		b.mu.Unlock()
	}
	return ch, unsubscribe
}

// SubscriberCount returns the current subscriber count. Primary
// use is tests and introspection; exposed over /events only if an
// operator asks.
func (b *Bus) SubscriberCount() int {
	if b == nil {
		return 0
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.subscribers)
}

// DroppedEvents returns the cumulative number of events dropped
// because a subscriber's channel buffer was full. Non-zero means
// an operator's /events watcher is falling behind.
func (b *Bus) DroppedEvents() int64 {
	if b == nil {
		return 0
	}
	return b.droppedEvents.Load()
}
