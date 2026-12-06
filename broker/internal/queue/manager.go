package queue

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/jedi-knights/holocron/proto"
)

// reservedPrefixes are the queue-name prefixes callers may not create
// per ADR-0006. "$holocron/" is reserved for broker-introspection
// topics visible to MQTT-style clients; "_holocron." is reserved for
// broker-internal metadata (schema registry, consumer offsets, idempotent
// producer dedup). Enforced at CreateQueue.
var reservedPrefixes = []string{"_holocron.", "$holocron/"}

// Manager is the slice-1 in-memory queue manager. It owns the set of
// queues and the per-queue pending-and-inflight state. One Manager per
// broker process (the broker's embed.Broker wraps one).
//
// Concurrency: Manager is safe for concurrent use. A single top-level
// mutex guards both the queue map and every queueState's internal
// slice/map, trading granularity for simplicity. A later slice can
// shard per-queue if contention measurements demand it.
//
// Non-goals for slice 1:
//   - persistence (slice 4 adds CBOR + .queue directory)
//   - visibility timeout + redelivery-on-timeout (slice 2)
//   - dead-letter queue (slice 3)
//   - wire protocol integration (slice 5)
type Manager struct {
	mu     sync.Mutex
	queues map[string]*queueState
	nextID uint64
}

// queueState holds one queue's pending + inflight messages. Pending is
// FIFO by publish order; inflight tracks deliveries awaiting Ack/Nack.
//
// inflight uses a map keyed by DeliveryID so Ack/Nack are O(1). On
// Nack, the record moves back to the HEAD of pending (so redelivery
// does not go to the back of the queue) — this preserves "nacks
// bubble back to the front" ergonomics; strict ordering across nacks
// is already documented as not guaranteed (see spec-review §2).
type queueState struct {
	name     string
	pending  []pendingRec
	inflight map[DeliveryID]*Delivery
}

// pendingRec couples a record with its cumulative delivery-count so a
// nack-then-reconsume increments the count without the manager
// re-walking history.
type pendingRec struct {
	record     proto.Record
	deliveries int32
}

// NewManager constructs an empty in-memory Manager.
func NewManager() *Manager {
	return &Manager{queues: make(map[string]*queueState)}
}

// CreateQueue registers a new queue by name. Returns ErrQueueExists if
// the name is already taken and ErrInvalidQueueName if the name is
// empty or carries a reserved prefix (ADR-0006).
func (m *Manager) CreateQueue(name string) error {
	if name == "" {
		return fmt.Errorf("%w: empty name", ErrInvalidQueueName)
	}
	for _, prefix := range reservedPrefixes {
		if strings.HasPrefix(name, prefix) {
			return fmt.Errorf("%w: reserved prefix %q", ErrInvalidQueueName, prefix)
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.queues[name]; exists {
		return fmt.Errorf("%w: %q", ErrQueueExists, name)
	}
	m.queues[name] = &queueState{
		name:     name,
		inflight: make(map[DeliveryID]*Delivery),
	}
	return nil
}

// Publish appends r to the named queue. Returns ErrQueueNotFound if
// the queue does not exist (auto-create is intentionally not a default;
// slice 7 may expose it as an admin-controlled flag).
func (m *Manager) Publish(ctx context.Context, name string, r proto.Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	q, ok := m.queues[name]
	if !ok {
		return fmt.Errorf("%w: %q", ErrQueueNotFound, name)
	}
	q.pending = append(q.pending, pendingRec{record: r})
	return nil
}

// Consume takes the oldest pending message off the named queue and
// hands it to consumer as a Delivery. Returns (nil, nil) when the queue
// exists but is empty — distinct from ErrQueueNotFound.
//
// The returned *Delivery remains in flight until Ack or Nack. In slice 1
// there is no visibility timeout, so a Delivery can stay in flight
// indefinitely — a consumer that fails to ack holds the message hostage
// until the broker is restarted. Slice 2 adds the timeout.
func (m *Manager) Consume(ctx context.Context, name, consumer string) (*Delivery, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	q, ok := m.queues[name]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrQueueNotFound, name)
	}
	if len(q.pending) == 0 {
		return nil, nil
	}
	head := q.pending[0]
	q.pending = q.pending[1:]
	m.nextID++
	id := DeliveryID(m.nextID)
	d := &Delivery{
		ID:            id,
		Queue:         name,
		Consumer:      consumer,
		Record:        head.record,
		DeliveryCount: head.deliveries + 1,
	}
	q.inflight[id] = d
	return d, nil
}

// Ack removes the delivery from the inflight set, completing the
// message's lifecycle. Returns ErrDeliveryNotFound if the ID is unknown
// (never existed, or already acked/nacked) so a double-ack surfaces
// rather than silently succeeding.
func (m *Manager) Ack(ctx context.Context, id DeliveryID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, q := range m.queues {
		if _, ok := q.inflight[id]; ok {
			delete(q.inflight, id)
			return nil
		}
	}
	return fmt.Errorf("%w: id=%d", ErrDeliveryNotFound, id)
}

// Nack puts the delivery back on the queue for redelivery, preserving
// the cumulative delivery count so a future Consume reports
// DeliveryCount+1. Nacked messages return to the HEAD of pending —
// "try again immediately" ergonomics matching how most queue clients
// expect nack to behave. Strict ordering across nacks is documented as
// not guaranteed; see docs/multimodel/spec-review.md §2.
func (m *Manager) Nack(ctx context.Context, id DeliveryID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, q := range m.queues {
		d, ok := q.inflight[id]
		if !ok {
			continue
		}
		delete(q.inflight, id)
		q.pending = append([]pendingRec{{record: d.Record, deliveries: d.DeliveryCount}}, q.pending...)
		return nil
	}
	return fmt.Errorf("%w: id=%d", ErrDeliveryNotFound, id)
}
