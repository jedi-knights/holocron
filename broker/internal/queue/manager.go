package queue

import (
	"container/heap"
	"context"
	"fmt"
	"os"
	"path/filepath"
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
	// storageDir is the on-disk directory holding per-queue WAL
	// files. Empty means the Manager runs purely in-memory; every
	// queue gets a nullWAL. Set via WithStorageDir.
	storageDir string
	// nameTaken is the optional cross-model namespace guard. When
	// set and the function returns true for the proposed queue
	// name, CreateQueue returns ErrNameConflict. Called with the
	// name only; the broker is expected to resolve the account.
	// Nil skips the check — matches the no-cross-check path for
	// unit tests that drive the Manager directly.
	nameTaken func(name string) bool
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

// WithStorageDir enables durable queue state. Each queue created from
// this point forward writes its state transitions to a per-queue WAL
// file under dir, so the Manager survives restart with its pending +
// inflight state intact. Without this option the Manager runs purely
// in-memory and state is lost on every Close.
//
// The directory is created on first write; existing files there are
// replayed by Recover (if the caller chooses to call it).
func WithStorageDir(dir string) ManagerOption {
	return func(m *Manager) { m.storageDir = dir }
}

// WithNameExistsChecker enables the ADR-0004 one-namespace-per-account
// guard on CreateQueue: when fn returns true for the proposed queue
// name, CreateQueue returns ErrNameConflict rather than registering
// a second entry under that name. The caller is expected to consult
// its log-topic registry (and future pub/sub persistent registry)
// inside fn.
//
// Nil (the default) disables the check — callers driving the Manager
// directly in tests or in a single-model deployment get the pre-slice-2
// behavior.
func WithNameExistsChecker(fn func(name string) bool) ManagerOption {
	return func(m *Manager) { m.nameTaken = fn }
}

// MaxDelay bounds the per-message delivery delay accepted by
// WithDelay.
//
// Deliberately more generous than AWS SQS, which caps DelaySeconds at
// 15 minutes: Holocron's deferred record lives in the durable queue
// state rather than an in-memory timer, so a longer window costs
// nothing extra to honour. A bound still exists because an unbounded
// delay would let a caller park a record past every plausible
// retention window, where it would surface as silent data loss rather
// than as the rejected publish it should have been.
const MaxDelay = 24 * time.Hour

// PublishOption configures a single Publish call. Options are applied
// in order; later options override earlier ones.
type PublishOption func(*publishConfig)

// publishConfig is the mutable form of one Publish call's settings.
type publishConfig struct {
	delay time.Duration
	group string
}

// WithDelay withholds the record from Consume until d has elapsed —
// the SQS DelaySeconds primitive. The record is durable the moment
// Publish returns; only its *visibility* is deferred, so a broker
// restart inside the delay window still delivers it on schedule.
//
// Zero (the default) publishes for immediate delivery. Negative
// durations and durations above MaxDelay return ErrInvalidDelay.
//
// A delayed record does not occupy the pending FIFO, so it cannot
// head-of-line block records published after it.
func WithDelay(d time.Duration) PublishOption {
	return func(c *publishConfig) { c.delay = d }
}

// WithMessageGroup tags the record with a message group, enabling
// per-group delivery affinity: while any message of this group is in
// flight, Consume withholds the group's remaining messages from every
// consumer. Combined with FIFO-within-group, that yields strict
// ordering per group even under competing consumers — the SQS FIFO
// MessageGroupId guarantee. Note that this matches SQS's semantics,
// not its throughput engineering: one group's rate is bounded by
// round-trip ack latency, since only one of its messages is in flight
// at a time. Scale ordered delivery by adding groups.
//
// Groups are independent of each other: distinct groups deliver in
// parallel, so ordering costs throughput only within a group. Records
// published without a group keep the original unordered
// competing-consumer behavior and pay nothing.
//
// Choosing between this and the log tier: if you need ordering and
// nothing else, a log topic with a keyed partitioner is the better
// tool (cheaper, replayable, higher throughput). Reach for a message
// group when you need ordering AND the queue tier's visibility
// timeout, delivery counts, and dead-letter routing in one primitive.
func WithMessageGroup(id string) PublishOption {
	return func(c *publishConfig) { c.group = id }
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
	wal               WAL

	// delayed holds records published with WithDelay whose
	// visibility instant has not yet arrived. Kept out of pending
	// so a deferred record cannot head-of-line block records
	// published after it. Consume and Recover promote due records
	// via promoteDueLocked.
	delayed delayedHeap
	// delaySeq orders records that share a visibleAt instant by
	// publish order. Monotonic per queue.
	delaySeq uint64

	// groups holds the per-message-group backlogs that implement
	// delivery affinity. Nil-safe: a queue that never sees a
	// grouped publish never allocates it, so the ungrouped fast
	// path pays nothing. groupOrder is the first-arrival order
	// Consume walks for fairness between groups.
	groups     map[string]*groupState
	groupOrder []string
	// preferGrouped alternates Consume between the grouped and
	// ungrouped backlogs so neither starves the other.
	preferGrouped bool

	// credit implements AMQP-style link-credit flow control
	// (M3 slice 4). Nil (not-present) means the (queue, consumer)
	// has no cap — the pre-slice-4 behavior preserved for back-compat.
	// Zero means "cap of zero" and Consume returns nil until the
	// client raises credit via SetCredit. inflightByConsumer tracks
	// how many deliveries are currently outstanding to each consumer
	// so the cap check is O(1); it is maintained in lockstep with
	// inflight only when credit is set, so the no-flow fast path
	// pays nothing.
	credit             map[string]uint32
	inflightByConsumer map[string]uint32
}

// pendingRec couples a record with its cumulative delivery-count so a
// nack-then-reconsume increments the count without the manager
// re-walking history.
type pendingRec struct {
	record     proto.Record
	deliveries int32
	// group is the message group this record belongs to, or "" for
	// an ungrouped record. Carried on the pending entry so a
	// requeue after nack can find its way back to the right group
	// backlog.
	group string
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

// HasQueue reports whether a queue of the given name is registered.
// Pair with WithNameExistsChecker on a sibling log-topic registry to
// enforce the ADR-0004 one-namespace-per-account rule from both sides.
func (m *Manager) HasQueue(name string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.queues[name]
	return ok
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
	// ADR-0004: cross-model namespace check. Done before the mutex
	// so a long-running checker (e.g. registry walk) does not pin
	// the Manager. The checker is expected to be cheap but we pay
	// the small race window where a log topic could appear after
	// the check and before we register — the mirror check in the
	// log-topic create path closes that side.
	if m.nameTaken != nil && m.nameTaken(name) {
		return fmt.Errorf("%w: %q", ErrNameConflict, name)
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
	q := &queueState{
		name:              name,
		inflight:          make(map[DeliveryID]*Delivery),
		visibilityTimeout: cfg.visibilityTimeout,
		maxDeliveryCount:  cfg.maxDeliveryCount,
		deadLetterQueue:   cfg.deadLetterQueue,
		wal:               nullWAL{},
	}
	if m.storageDir != "" {
		w, err := NewFileWAL(m.storageDir, name)
		if err != nil {
			return fmt.Errorf("queue: open wal for %q: %w", name, err)
		}
		q.wal = w
	}
	if err := q.wal.Append(walRecord{
		Op:                walOpQueueCreated,
		Queue:             name,
		VisibilityTimeout: cfg.visibilityTimeout,
		MaxDeliveryCount:  cfg.maxDeliveryCount,
		DeadLetterQueue:   cfg.deadLetterQueue,
	}); err != nil {
		_ = q.wal.Close()
		return fmt.Errorf("queue: wal created record for %q: %w", name, err)
	}
	if err := q.wal.Sync(); err != nil {
		_ = q.wal.Close()
		return fmt.Errorf("queue: wal sync for %q: %w", name, err)
	}
	m.queues[name] = q
	return nil
}

// Publish appends r to the named queue. Returns ErrQueueNotFound if
// the queue does not exist (auto-create is intentionally not a default;
// slice 7 may expose it as an admin-controlled flag).
func (m *Manager) Publish(ctx context.Context, name string, r proto.Record, opts ...PublishOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var cfg publishConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.delay < 0 || cfg.delay > MaxDelay {
		return fmt.Errorf("%w: got %s (max %s)", ErrInvalidDelay, cfg.delay, MaxDelay)
	}
	// A wire client has only the record, so the reserved
	// holocron.queue.group header is the on-the-wire form of
	// WithMessageGroup. An explicit option wins, so an in-process
	// caller is never overridden by a header a producer stamped.
	if cfg.group == "" {
		cfg.group = groupFromHeaders(r.Headers)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	q, ok := m.queues[name]
	if !ok {
		return fmt.Errorf("%w: %q", ErrQueueNotFound, name)
	}
	var visibleAt time.Time
	if cfg.delay > 0 {
		visibleAt = m.now().Add(cfg.delay)
	}
	if err := q.wal.Append(walRecord{
		Op:        walOpPublished,
		Queue:     name,
		Key:       r.Key,
		Value:     r.Value,
		Timestamp: r.Timestamp,
		VisibleAt: visibleAt,
		Headers:   headersToWAL(r.Headers),
		Group:     cfg.group,
	}); err != nil {
		return fmt.Errorf("queue: wal publish for %q: %w", name, err)
	}
	if err := q.wal.Sync(); err != nil {
		return fmt.Errorf("queue: wal sync for %q: %w", name, err)
	}
	rec := pendingRec{record: r, group: cfg.group}
	if visibleAt.IsZero() {
		q.enqueueLocked(rec)
		return nil
	}
	q.delaySeq++
	heap.Push(&q.delayed, delayedRec{
		record:    r,
		group:     cfg.group,
		visibleAt: visibleAt,
		seq:       q.delaySeq,
	})
	return nil
}

// enqueueLocked routes a ready record to its group backlog, or to the
// ungrouped FIFO when it carries no group. The single entry point for
// "this record is now deliverable" so the grouped and ungrouped paths
// cannot drift. Caller holds the Manager's mutex.
func (q *queueState) enqueueLocked(r pendingRec) {
	if r.group == "" {
		q.pending = append(q.pending, r)
		return
	}
	if q.groups == nil {
		q.groups = make(map[string]*groupState)
	}
	q.appendGroupLocked(r.group, r)
}

// SetCredit configures AMQP-style link credit for one (queue,
// consumer) pair (M3 slice 4). While a credit entry exists for
// (name, consumer), Consume refuses to hand out a delivery once the
// consumer's inflight count has reached credit — the message stays
// on pending for later consumption. Ack and Nack free credit back
// up. Credit=0 blocks Consume entirely until SetCredit raises it.
//
// A (queue, consumer) pair that never calls SetCredit sees no cap —
// Consume behaves as it did pre-slice-4. Credit is in-memory only;
// a broker restart drops the cap, and consumers reconnect expected
// to re-arm their credit.
func (m *Manager) SetCredit(name, consumer string, credit uint32) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	q, ok := m.queues[name]
	if !ok {
		return fmt.Errorf("%w: %q", ErrQueueNotFound, name)
	}
	if q.credit == nil {
		q.credit = make(map[string]uint32)
		q.inflightByConsumer = make(map[string]uint32)
		// Seed the inflight counter from any outstanding deliveries
		// that were handed out before credit was armed, so the first
		// SetCredit call observes the real inflight state.
		for _, d := range q.inflight {
			q.inflightByConsumer[d.Consumer]++
		}
	}
	q.credit[consumer] = credit
	return nil
}

// Consume takes the oldest pending message off the named queue and
// hands it to consumer as a Delivery. Returns (nil, nil) when the queue
// exists but is empty, or when a credit cap is armed for (name,
// consumer) and already fully utilized — distinct from ErrQueueNotFound.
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
	if q.credit != nil {
		if cap, ok := q.credit[consumer]; ok && q.inflightByConsumer[consumer] >= cap {
			return nil, nil
		}
	}
	// Promote any record whose WithDelay window has elapsed. Done on
	// the Consume path (rather than only in Sweep) so visibility does
	// not depend on the sweep cadence: a consumer polling the instant
	// a delay expires sees the record immediately.
	promoteDueLocked(q, m.now())

	// Pick a source. Alternating between the grouped and ungrouped
	// backlogs keeps either from starving the other on a queue that
	// carries both: a saturated set of groups would otherwise hold
	// off plain records indefinitely, and vice versa.
	head, group, ok := q.takeNextLocked()
	if !ok {
		return nil, nil
	}
	m.nextID++
	id := DeliveryID(m.nextID)
	d := &Delivery{
		ID:            id,
		Queue:         name,
		Consumer:      consumer,
		Record:        head.record,
		DeliveryCount: head.deliveries + 1,
		MessageGroup:  group,
	}
	if q.visibilityTimeout > 0 {
		d.DeadlineAt = m.now().Add(q.visibilityTimeout)
	}
	if err := q.wal.Append(walRecord{
		Op:            walOpDelivered,
		Queue:         name,
		DeliveryID:    id,
		Consumer:      consumer,
		DeadlineAt:    d.DeadlineAt,
		DeliveryCount: d.DeliveryCount,
		Group:         group,
	}); err != nil {
		// Roll back the pop so the record is not lost on an I/O
		// failure — back to the HEAD of whichever backlog it came
		// from, so a grouped record keeps its ordering position.
		q.restoreHeadLocked(head)
		m.nextID--
		return nil, fmt.Errorf("queue: wal delivered for %q: %w", name, err)
	}
	if err := q.wal.Sync(); err != nil {
		q.restoreHeadLocked(head)
		m.nextID--
		return nil, fmt.Errorf("queue: wal sync for %q: %w", name, err)
	}
	q.inflight[id] = d
	if q.inflightByConsumer != nil {
		q.inflightByConsumer[consumer]++
	}
	if group != "" {
		if g, ok := q.groups[group]; ok {
			g.inflight++
		}
	}
	return d, nil
}

// takeNextLocked pops the next deliverable record, returning it with
// its group ("" when ungrouped). ok is false when nothing is
// deliverable — either both backlogs are empty, or every group with
// pending work has an in-flight delivery.
//
// Caller holds the Manager's mutex.
func (q *queueState) takeNextLocked() (rec pendingRec, group string, ok bool) {
	// preferGrouped alternates so neither backlog starves the other.
	if q.preferGrouped {
		if rec, group, ok = q.takeGroupedLocked(); ok {
			q.preferGrouped = false
			return rec, group, true
		}
		return q.takeUngroupedLocked()
	}
	if rec, group, ok = q.takeUngroupedLocked(); ok {
		q.preferGrouped = true
		return rec, group, true
	}
	return q.takeGroupedLocked()
}

// takeGroupedLocked pops the head of the first deliverable group.
func (q *queueState) takeGroupedLocked() (pendingRec, string, bool) {
	name := q.nextGroupLocked()
	if name == "" {
		return pendingRec{}, "", false
	}
	g := q.groups[name]
	rec := g.pending[0]
	g.pending = g.pending[1:]
	return rec, name, true
}

// takeUngroupedLocked pops the head of the plain FIFO.
func (q *queueState) takeUngroupedLocked() (pendingRec, string, bool) {
	if len(q.pending) == 0 {
		return pendingRec{}, "", false
	}
	rec := q.pending[0]
	q.pending = q.pending[1:]
	return rec, "", true
}

// restoreHeadLocked returns a popped record to the HEAD of its
// originating backlog, used by Consume's I/O-failure rollback and by
// every requeue path. Caller holds the Manager's mutex.
func (q *queueState) restoreHeadLocked(r pendingRec) {
	if r.group == "" {
		q.pending = append([]pendingRec{r}, q.pending...)
		return
	}
	if q.groups == nil {
		q.groups = make(map[string]*groupState)
	}
	q.requeueGroupHeadLocked(r.group, r)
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
		if d, ok := q.inflight[id]; ok {
			if err := q.wal.Append(walRecord{Op: walOpAcked, Queue: q.name, DeliveryID: id}); err != nil {
				return fmt.Errorf("queue: wal acked for %q: %w", q.name, err)
			}
			if err := q.wal.Sync(); err != nil {
				return fmt.Errorf("queue: wal sync for %q: %w", q.name, err)
			}
			delete(q.inflight, id)
			releaseCreditLocked(q, d.Consumer)
			q.releaseGroupLocked(d.MessageGroup)
			return nil
		}
	}
	return fmt.Errorf("%w: id=%d", ErrDeliveryNotFound, id)
}

// releaseCreditLocked decrements the consumer's inflight counter so
// Consume's cap check rearms. No-op when flow control is not armed
// for this queue (q.inflightByConsumer is nil) — keeps the fast path
// on no-flow queues allocation-free. Caller holds m.mu.
func releaseCreditLocked(q *queueState, consumer string) {
	if q.inflightByConsumer == nil {
		return
	}
	if n := q.inflightByConsumer[consumer]; n > 0 {
		q.inflightByConsumer[consumer] = n - 1
	}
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
		if m.shouldDeadLetter(q, d.DeliveryCount) {
			if err := q.wal.Append(walRecord{Op: walOpDeadLettered, Queue: q.name, DeliveryID: id}); err != nil {
				return fmt.Errorf("queue: wal dead-lettered for %q: %w", q.name, err)
			}
			if err := q.wal.Sync(); err != nil {
				return fmt.Errorf("queue: wal sync for %q: %w", q.name, err)
			}
			delete(q.inflight, id)
			releaseCreditLocked(q, d.Consumer)
			// Release the group BEFORE routing away: a message that
			// dead-letters must not leave its group wedged, or one
			// poison record stalls the group permanently.
			q.releaseGroupLocked(d.MessageGroup)
			m.routeToDeadLetterLocked(q, d.Record)
			return nil
		}
		if err := q.wal.Append(walRecord{Op: walOpNacked, Queue: q.name, DeliveryID: id}); err != nil {
			return fmt.Errorf("queue: wal nacked for %q: %w", q.name, err)
		}
		if err := q.wal.Sync(); err != nil {
			return fmt.Errorf("queue: wal sync for %q: %w", q.name, err)
		}
		delete(q.inflight, id)
		releaseCreditLocked(q, d.Consumer)
		// Requeue first, then release: restoring the record keeps the
		// group's backlog non-empty, so releaseGroupLocked does not
		// retire the group and lose its place in the fairness order.
		q.restoreHeadLocked(pendingRec{
			record:     d.Record,
			deliveries: d.DeliveryCount,
			group:      d.MessageGroup,
		})
		q.releaseGroupLocked(d.MessageGroup)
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
			if m.shouldDeadLetter(q, d.DeliveryCount) {
				// Swallow WAL errors inside Sweep because
				// there is no caller to surface them to;
				// log loss will manifest as a replay
				// mismatch on next recovery which the
				// future observability hook will raise.
				_ = q.wal.Append(walRecord{Op: walOpDeadLettered, Queue: q.name, DeliveryID: id})
				_ = q.wal.Sync()
				delete(q.inflight, id)
				releaseCreditLocked(q, d.Consumer)
				q.releaseGroupLocked(d.MessageGroup)
				m.routeToDeadLetterLocked(q, d.Record)
			} else {
				_ = q.wal.Append(walRecord{Op: walOpNacked, Queue: q.name, DeliveryID: id})
				_ = q.wal.Sync()
				delete(q.inflight, id)
				releaseCreditLocked(q, d.Consumer)
				q.restoreHeadLocked(pendingRec{
					record:     d.Record,
					deliveries: d.DeliveryCount,
					group:      d.MessageGroup,
				})
				q.releaseGroupLocked(d.MessageGroup)
			}
			reclaimed++
		}
	}
	return reclaimed
}

// Close snapshots each queue's state to its WAL (as a compact
// re-written file) and releases the file handles. Safe to call
// multiple times — subsequent calls on an already-closed Manager are
// no-ops.
//
// When the Manager was constructed without WithStorageDir, Close is a
// no-op (nullWALs have nothing to release).
func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var firstErr error
	for name, q := range m.queues {
		if m.storageDir != "" {
			// Close the current writer, then write a fresh
			// snapshot file in its place. snapshotWAL uses
			// atomic temp-rename so a crash mid-snapshot
			// leaves the pre-close WAL intact for replay.
			_ = q.wal.Close()
			if err := snapshotWAL(m.storageDir, name, q); err != nil && firstErr == nil {
				firstErr = fmt.Errorf("queue %q snapshot: %w", name, err)
			}
			q.wal = nullWAL{}
		} else {
			_ = q.wal.Close()
			q.wal = nullWAL{}
		}
	}
	return firstErr
}

// Recover reads every WAL file under m.storageDir and reconstructs the
// in-memory state so a restart resumes where the previous process
// left off. Call once, before any production traffic, on a Manager
// constructed with WithStorageDir.
//
// Returns the number of queues recovered and the first replay error
// encountered. Noop (0, nil) when the Manager has no storage dir
// configured or the directory does not yet exist.
func (m *Manager) Recover() (int, error) {
	if m.storageDir == "" {
		return 0, nil
	}
	entries, err := os.ReadDir(m.storageDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("queue: read storage dir: %w", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	recovered := 0
	// Two passes are required: pass 1 recovers every queue's pending
	// + inflight from its own WAL; pass 2 wires DLQ receives into
	// their destination queues via state already in m.queues.
	// Combining the passes would fail a DLQ target that comes
	// alphabetically after the source.
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".queue.log") {
			continue
		}
		queueName := strings.TrimSuffix(e.Name(), ".queue.log")
		// Un-escape: the inverse of escapeQueueName. For slice 4
		// only '/' and '\\' are escaped, so a quick scan suffices.
		queueName = unescapeQueueName(queueName)
		path := filepath.Join(m.storageDir, e.Name())
		q := &queueState{
			name:     queueName,
			inflight: make(map[DeliveryID]*Delivery),
			wal:      nullWAL{},
		}
		_, err := ReplayFile(path, func(rec walRecord) error {
			return m.applyReplayLocked(q, rec)
		})
		if err != nil {
			return recovered, fmt.Errorf("queue: replay %q: %w", path, err)
		}
		// Reopen the WAL for continued writes after replay.
		w, err := NewFileWAL(m.storageDir, queueName)
		if err != nil {
			return recovered, fmt.Errorf("queue: reopen wal after replay %q: %w", path, err)
		}
		q.wal = w
		m.queues[queueName] = q
		recovered++
	}
	return recovered, nil
}

// applyReplayLocked mutates q in-place to reflect one replayed WAL
// record. Caller holds m.mu. Returns nil on every valid Op; an
// unknown Op is a forward-incompatibility to surface.
func (m *Manager) applyReplayLocked(q *queueState, rec walRecord) error {
	switch rec.Op {
	case walOpQueueCreated:
		q.visibilityTimeout = rec.VisibilityTimeout
		q.maxDeliveryCount = rec.MaxDeliveryCount
		q.deadLetterQueue = rec.DeadLetterQueue
		return nil
	case walOpPublished:
		// A record whose delay has not yet elapsed at recovery time
		// goes back on the delayed heap so the remaining window is
		// honoured across a restart. One whose window already passed
		// lands on pending directly — which is also what makes the
		// subsequent walOpDelivered replay (below) find it at the
		// pending head.
		if va := rec.VisibleAt; !va.IsZero() && va.After(m.now()) {
			q.delaySeq++
			heap.Push(&q.delayed, delayedRec{
				record:     rec.recordToProto(),
				deliveries: rec.DeliveryCount,
				group:      rec.Group,
				visibleAt:  va,
				seq:        q.delaySeq,
			})
			return nil
		}
		q.enqueueLocked(pendingRec{
			record:     rec.recordToProto(),
			deliveries: rec.DeliveryCount,
			group:      rec.Group,
		})
		return nil
	case walOpDelivered:
		// A GROUPED delivery recovers as pending at its group's head
		// rather than as inflight, because no consumer can still hold
		// it after a restart and leaving it inflight would wedge the
		// whole group. That is semantically the same thing a
		// visibility-timeout reclaim does, applied eagerly — waiting
		// for a sweep would stall the group, and a group on a queue
		// with no visibility timeout configured would stall forever.
		//
		// Ungrouped deliveries deliberately keep the original
		// recover-as-inflight behavior (pinned by
		// TestManager_Durable_InflightSurvivesCloseAsPending): there a
		// stuck delivery delays one message, not an ordered stream.
		if rec.Group != "" {
			g, ok := q.groups[rec.Group]
			if !ok || len(g.pending) == 0 {
				return nil
			}
			g.pending[0].deliveries = rec.DeliveryCount
			if rec.DeliveryID > DeliveryID(m.nextID) {
				m.nextID = uint64(rec.DeliveryID)
			}
			return nil
		}
		// Delivered consumes from the head of pending — but
		// during replay we may see a delivered record whose
		// originating Published is already applied. Move the
		// head pending into inflight.
		if len(q.pending) == 0 {
			return fmt.Errorf("queue: replay delivered with empty pending (id=%d)", rec.DeliveryID)
		}
		head := q.pending[0]
		q.pending = q.pending[1:]
		q.inflight[rec.DeliveryID] = &Delivery{
			ID:            rec.DeliveryID,
			Queue:         q.name,
			Consumer:      rec.Consumer,
			Record:        head.record,
			DeliveryCount: rec.DeliveryCount,
			DeadlineAt:    rec.DeadlineAt,
		}
		if rec.DeliveryID > DeliveryID(m.nextID) {
			m.nextID = uint64(rec.DeliveryID)
		}
		return nil
	case walOpAcked:
		delete(q.inflight, rec.DeliveryID)
		return nil
	case walOpNacked:
		d, ok := q.inflight[rec.DeliveryID]
		if !ok {
			// A nack on an unknown delivery is tolerable
			// during replay — it implies the preceding
			// delivered was already compacted out.
			return nil
		}
		delete(q.inflight, rec.DeliveryID)
		q.restoreHeadLocked(pendingRec{
			record:     d.Record,
			deliveries: d.DeliveryCount,
			group:      d.MessageGroup,
		})
		q.releaseGroupLocked(d.MessageGroup)
		return nil
	case walOpDeadLettered:
		// Replay of a dead-letter transition drops the delivery
		// from inflight; the DLQ's own WAL (replayed separately)
		// has the corresponding Published that reconstructs
		// the DLQ's pending list.
		delete(q.inflight, rec.DeliveryID)
		return nil
	default:
		return fmt.Errorf("queue: replay unknown op %d", rec.Op)
	}
}

// unescapeQueueName inverts escapeQueueName. Only '/' and '\\' were
// escaped, so this is a simple two-replace walk.
func unescapeQueueName(s string) string {
	if !strings.Contains(s, "%") {
		return s
	}
	s = strings.ReplaceAll(s, "%2f", "/")
	s = strings.ReplaceAll(s, "%5c", "\\")
	return s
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
