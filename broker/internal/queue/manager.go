package queue

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jedi-knights/holocron/proto"
)

// reservedPrefixes are the queue-name prefixes callers may not create
// per ADR-0006. "$holocron/" is reserved for broker-introspection
// topics visible to MQTT-style clients; "_holocron." is reserved for
// broker-internal metadata (schema registry, consumer offsets, idempotent
// producer dedup). Enforced at CreateQueue.
var reservedPrefixes = []string{"_holocron.", "$holocron/"}

// Manager owns the in-memory queue overlay: per-queue pending and
// inflight state plus the visibility-timeout sweep that redelivers
// messages whose consumer failed to Ack in time.
//
// Concurrency: Manager is safe for concurrent use. A single top-level
// mutex guards both the queue map and every queueState's internal
// slice/map, trading granularity for simplicity. A later slice can
// shard per-queue if contention measurements demand it.
//
// Non-goals still outstanding after slice 2:
//   - persistence (slice 4 adds CBOR + .queue directory)
//   - dead-letter queue (slice 3)
//   - wire protocol integration (slice 5)
type Manager struct {
	mu     sync.Mutex
	queues map[string]*queueState
	nextID uint64
	// now returns the current instant. Injected for tests via
	// WithClock so visibility-timeout behavior is deterministic
	// without sleeping. Defaults to time.Now in NewManager.
	now func() time.Time
}

// ManagerOption configures a Manager at construction. Options are
// applied in order; later options override earlier ones.
type ManagerOption func(*Manager)

// WithClock supplies the function the Manager uses to read the current
// instant. Production code should not supply this (the default time.Now
// is correct). Tests supply a fake clock so visibility expiry can be
// observed deterministically.
func WithClock(now func() time.Time) ManagerOption {
	return func(m *Manager) { m.now = now }
}

// QueueOption configures a queue at CreateQueue time. Options are
// applied in order; later options override earlier ones.
type QueueOption func(*queueConfig)

// queueConfig is the mutable form of a queue's creation-time settings.
// Promoted into queueState after validation.
type queueConfig struct {
	visibilityTimeout time.Duration
	maxDeliveryCount  int32
	deadLetterQueue   string
}

// WithVisibilityTimeout sets the per-delivery timeout for the queue.
// A positive d means any delivery not Acked or Nacked within d after
// it was handed to a consumer becomes available for redelivery (with
// DeliveryCount+1) on the next Sweep. Zero (the default) disables
// visibility-timeout redelivery — a delivery stays in flight until
// explicit Ack or Nack.
func WithVisibilityTimeout(d time.Duration) QueueOption {
	return func(c *queueConfig) { c.visibilityTimeout = d }
}

// WithMaxDeliveryCount caps the number of times a message is delivered
// to a consumer before it is routed to the configured dead-letter
// queue. A positive n means "attempt delivery up to n times; after n
// nacks or visibility-timeout reclaims, send to the DLQ." Zero (the
// default) means no cap — messages redeliver indefinitely.
//
// Requires a dead-letter queue to be configured via WithDeadLetterQueue.
// CreateQueue returns ErrInvalidMaxDeliveryCount if n is negative.
func WithMaxDeliveryCount(n int32) QueueOption {
	return func(c *queueConfig) { c.maxDeliveryCount = n }
}

// WithDeadLetterQueue names an already-created queue that will receive
// messages exceeding this queue's max delivery count. The target queue
// must exist at CreateQueue time (strict dependency — no auto-create
// in M1 slice 3) so misrouted messages do not fall into a hole on
// threshold.
//
// Pass the empty string to disable dead-letter routing (the default).
func WithDeadLetterQueue(name string) QueueOption {
	return func(c *queueConfig) { c.deadLetterQueue = name }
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
	name              string
	pending           []pendingRec
	inflight          map[DeliveryID]*Delivery
	visibilityTimeout time.Duration
	maxDeliveryCount  int32
	deadLetterQueue   string
}

// pendingRec couples a record with its cumulative delivery-count so a
// nack-then-reconsume increments the count without the manager
// re-walking history.
type pendingRec struct {
	record     proto.Record
	deliveries int32
}

// NewManager constructs an empty in-memory Manager. Zero or more
// ManagerOptions configure clock injection and future broker-level
// knobs; the no-argument call is the production-default path.
func NewManager(opts ...ManagerOption) *Manager {
	m := &Manager{
		queues: make(map[string]*queueState),
		now:    time.Now,
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// CreateQueue registers a new queue by name. Returns ErrQueueExists if
// the name is already taken and ErrInvalidQueueName if the name is
// empty or carries a reserved prefix (ADR-0006).
//
// Optional QueueOptions (e.g. WithVisibilityTimeout) configure
// per-queue behavior; they are evaluated before the queue is inserted
// so a rejected option does not leave the Manager in a partial state.
func (m *Manager) CreateQueue(name string, opts ...QueueOption) error {
	if name == "" {
		return fmt.Errorf("%w: empty name", ErrInvalidQueueName)
	}
	for _, prefix := range reservedPrefixes {
		if strings.HasPrefix(name, prefix) {
			return fmt.Errorf("%w: reserved prefix %q", ErrInvalidQueueName, prefix)
		}
	}
	var cfg queueConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.maxDeliveryCount < 0 {
		return fmt.Errorf("%w: got %d", ErrInvalidMaxDeliveryCount, cfg.maxDeliveryCount)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.queues[name]; exists {
		return fmt.Errorf("%w: %q", ErrQueueExists, name)
	}
	if cfg.deadLetterQueue != "" {
		if _, ok := m.queues[cfg.deadLetterQueue]; !ok {
			return fmt.Errorf("%w: %q (for queue %q)", ErrDeadLetterQueueNotFound, cfg.deadLetterQueue, name)
		}
	}
	m.queues[name] = &queueState{
		name:              name,
		inflight:          make(map[DeliveryID]*Delivery),
		visibilityTimeout: cfg.visibilityTimeout,
		maxDeliveryCount:  cfg.maxDeliveryCount,
		deadLetterQueue:   cfg.deadLetterQueue,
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
// If the queue was created with WithVisibilityTimeout(d > 0), the
// returned Delivery's DeadlineAt is set to `now + d`; Sweep moves
// expired deliveries back to pending with an incremented
// DeliveryCount. Without a visibility timeout the delivery stays in
// flight until explicit Ack or Nack.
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
	if q.visibilityTimeout > 0 {
		d.DeadlineAt = m.now().Add(q.visibilityTimeout)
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
//
// If the source queue was created with WithMaxDeliveryCount and the
// current delivery is already at the limit, the record is routed to
// the configured dead-letter queue instead of being requeued.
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
		if m.shouldDeadLetter(q, d.DeliveryCount) {
			m.routeToDeadLetterLocked(q, d.Record)
			return nil
		}
		q.pending = append([]pendingRec{{record: d.Record, deliveries: d.DeliveryCount}}, q.pending...)
		return nil
	}
	return fmt.Errorf("%w: id=%d", ErrDeliveryNotFound, id)
}

// shouldDeadLetter reports whether a delivery with the supplied
// DeliveryCount should be routed to the DLQ rather than requeued on
// the source. True exactly when the source has a positive
// maxDeliveryCount and the current delivery is already at or above it.
func (m *Manager) shouldDeadLetter(q *queueState, currentDeliveryCount int32) bool {
	return q.maxDeliveryCount > 0 && currentDeliveryCount >= q.maxDeliveryCount
}

// routeToDeadLetterLocked appends r to the source queue's configured
// DLQ. Caller holds m.mu. Silently drops if the DLQ was validated at
// CreateQueue but has since been deleted (DeleteQueue is not in M1
// slice 3, so this is a defensive no-op rather than an error path for
// the current scope).
func (m *Manager) routeToDeadLetterLocked(src *queueState, r proto.Record) {
	if src.deadLetterQueue == "" {
		return
	}
	dlq, ok := m.queues[src.deadLetterQueue]
	if !ok {
		return
	}
	dlq.pending = append(dlq.pending, pendingRec{record: r})
}

// Sweep reclaims every inflight delivery whose DeadlineAt has passed
// the current clock, re-queuing it at the HEAD of pending with the
// delivery count preserved so a subsequent Consume reports
// DeliveryCount+1. Returns the number of deliveries reclaimed.
//
// Intended to be driven by Serve's internal ticker in production, but
// also callable directly by tests that want deterministic timeout
// behavior with an injected fake clock.
func (m *Manager) Sweep() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	reclaimed := 0
	for _, q := range m.queues {
		for id, d := range q.inflight {
			if d.DeadlineAt.IsZero() || !d.DeadlineAt.Before(now) {
				continue
			}
			delete(q.inflight, id)
			if m.shouldDeadLetter(q, d.DeliveryCount) {
				m.routeToDeadLetterLocked(q, d.Record)
			} else {
				q.pending = append([]pendingRec{{record: d.Record, deliveries: d.DeliveryCount}}, q.pending...)
			}
			reclaimed++
		}
	}
	return reclaimed
}

// Serve runs the visibility-timeout sweep on a background goroutine at
// the supplied interval until ctx is cancelled. Callers that do not
// need background sweeping (tests, or deployments that drive Sweep
// manually) may skip Serve entirely.
//
// The interval is a trade-off: smaller means reclaimed deliveries are
// returned to pending faster, at the cost of more wake-ups. A typical
// production choice is `visibilityTimeout / 10` so a message whose
// deadline passes is reclaimed within 10% of the timeout window.
func (m *Manager) Serve(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.Sweep()
		}
	}
}
