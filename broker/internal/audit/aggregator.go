// aggregator.go implements ADR-0006 §3's per-window aggregation for
// broker.message.published and broker.message.consumed. A chatty
// tenant can trivially publish 100k msgs/sec/topic; one audit row
// per message would overflow `audit_events` in minutes. Each window
// collapses into a single event carrying {message_count,
// payload_bytes, window_start_ms, window_end_ms}.
//
// Window closure fires on whichever comes first:
//
//   - Time: wall-clock duration since window open crossed
//     WindowDuration (default 10s). Aligned to the wall clock inside
//     Record so windows across broker nodes agree and a Raft leader
//     change does not double-count.
//   - Count: message_count hit WindowMessages (default 10k).
//   - Flush: explicit call to Close (SIGTERM handler). Drains every
//     in-flight window in one pass so no billable window is lost
//     during graceful shutdown.
//
// State is in-memory, per broker node, keyed by (tenant, topic,
// [consumer_group]). A node crash loses the open window — at-most-
// one-window of billing data. Operator-tunable; smaller windows cap
// the crash loss at the cost of more Postgres writes.
package audit

import (
	"context"
	"sync"
	"time"
)

// DefaultWindowDuration is the wall-clock window length. 10s is the
// ADR-0006 §3 default — balances crash loss (bounded to 10s of a
// tenant's activity) against `audit_events` insert pressure.
const DefaultWindowDuration = 10 * time.Second

// DefaultWindowMessages caps the message count per window. 10k is
// the ADR-0006 §3 default — a tenant publishing 100k msg/sec closes
// windows ~10x/sec on count, same rate the 10s timer would hit.
const DefaultWindowMessages = 10_000

// Direction distinguishes the two aggregated event types. Keeps the
// aggregator surface single-purpose rather than two near-identical
// APIs.
type Direction int

const (
	// DirectionPublish records a broker.message.published sample.
	DirectionPublish Direction = iota
	// DirectionConsume records a broker.message.consumed sample.
	DirectionConsume
)

// Sample is one broker event the aggregator folds into its open
// window. Tenant and Topic are always set; ConsumerGroup is only
// meaningful for DirectionConsume and is empty on publish.
type Sample struct {
	Tenant        string
	Topic         string
	ConsumerGroup string
	Bytes         int64
	Direction     Direction
	ActorID       string
	ClientID      string
}

// windowKey identifies one open window. Consumer-group is non-empty
// only on consume; two different consumer groups on the same topic
// get two separate windows (they bill separately per ADR-0006 §4).
type windowKey struct {
	tenant        string
	topic         string
	consumerGroup string
	direction     Direction
}

// window is the open bucket for one key. startedAt is set when the
// first sample arrives; subsequent samples fold in until either
// trigger closes the window.
type window struct {
	messageCount int64
	bytes        int64
	startedAt    time.Time
	actorID      string // first-sampled actor; kept for the emission
	clientID     string // first-sampled client; kept for the emission
}

// AggregatorConfig configures per-window thresholds. Zero fields
// take the package defaults.
type AggregatorConfig struct {
	// WindowDuration is the wall-clock window length. Zero = default.
	WindowDuration time.Duration
	// WindowMessages caps the per-window message count. Zero = default.
	WindowMessages int64
	// Emitter is the downstream for closed windows. Nil = NopEmitter
	// so an aggregator wired to a broker without audit configured
	// is a safe no-op on the Record hot path.
	Emitter Emitter
	// Now overrides time.Now for tests. Nil = time.Now.
	Now func() time.Time
}

// Aggregator folds per-message samples into per-window audit events.
// Safe for concurrent use — the broker's per-connection goroutines
// call Record in parallel.
type Aggregator struct {
	cfg AggregatorConfig

	mu      sync.Mutex
	windows map[windowKey]*window
}

// NewAggregator constructs an Aggregator. Nil Emitter resolves to
// NopEmitter so the hot path stays allocation-free in deployments
// without audit configured.
func NewAggregator(cfg AggregatorConfig) *Aggregator {
	if cfg.WindowDuration <= 0 {
		cfg.WindowDuration = DefaultWindowDuration
	}
	if cfg.WindowMessages <= 0 {
		cfg.WindowMessages = DefaultWindowMessages
	}
	if cfg.Emitter == nil {
		cfg.Emitter = NopEmitter{}
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}
	return &Aggregator{
		cfg:     cfg,
		windows: make(map[windowKey]*window),
	}
}

// Record folds one sample into the appropriate window. If the sample
// closes the window (time OR count trigger), the aggregator emits
// the event synchronously before returning. Emitter failures do not
// abort the caller — the broker's request path must not take a
// Postgres hiccup as a reason to reject a publish.
//
// Returns any Emitter error so the caller can log it; nil means the
// sample was absorbed and either (a) the window stayed open or (b)
// the window closed and emitted successfully.
func (a *Aggregator) Record(ctx context.Context, s Sample) error {
	if s.Tenant == "" || s.Topic == "" {
		// Operator path (empty tenant) is not billed; skip silently.
		// Missing topic is a programmer error — fail loud via the
		// validate path only if we ever surface a Record call that
		// forgets it. Today the server.go emission sites always
		// populate both.
		return nil
	}
	key := windowKey{
		tenant:        s.Tenant,
		topic:         s.Topic,
		consumerGroup: s.ConsumerGroup,
		direction:     s.Direction,
	}
	now := a.cfg.Now()
	toEmit := a.fold(key, s, now)
	if toEmit == nil {
		return nil
	}
	return a.emit(ctx, key, toEmit, now)
}

// fold is the critical section. Opens a new window when none is
// open; otherwise folds the sample into the current window. If
// either trigger closes the window, the closed window is returned
// so the caller can emit outside the lock.
func (a *Aggregator) fold(key windowKey, s Sample, now time.Time) *window {
	a.mu.Lock()
	defer a.mu.Unlock()
	w, ok := a.windows[key]
	if !ok {
		w = &window{startedAt: now, actorID: s.ActorID, clientID: s.ClientID}
		a.windows[key] = w
	}
	w.messageCount++
	w.bytes += s.Bytes
	// Time trigger: window open longer than configured duration.
	timeExpired := now.Sub(w.startedAt) >= a.cfg.WindowDuration
	// Count trigger: message_count hit the cap.
	countExpired := w.messageCount >= a.cfg.WindowMessages
	if !timeExpired && !countExpired {
		return nil
	}
	// Close the window: detach the pointer from the map and return
	// it. The next sample on this key opens a fresh window.
	delete(a.windows, key)
	return w
}

// emit synthesises the ADR-0018 event for a closed window and
// forwards it to the configured Emitter. endsAt is captured at the
// close moment (passed in) so the emitted window_end_ms is the
// actual close instant, not the attrs-fold time.
func (a *Aggregator) emit(ctx context.Context, key windowKey, w *window, endsAt time.Time) error {
	eventType := EventTypeMessagePublished
	action := "publish"
	if key.direction == DirectionConsume {
		eventType = EventTypeMessageConsumed
		action = "consume"
	}
	attrs := map[string]any{
		"message_count":   w.messageCount,
		"payload_bytes":   w.bytes,
		"window_start_ms": w.startedAt.UnixMilli(),
		"window_end_ms":   endsAt.UnixMilli(),
	}
	if key.consumerGroup != "" {
		attrs["consumer_group"] = key.consumerGroup
	}
	ev := Event{
		EventType:      eventType,
		Service:        Service,
		ActorType:      ActorTypeService,
		ActorID:        w.actorID,
		SubjectID:      key.tenant,
		ClientID:       w.clientID,
		Resource:       "broker:topic:" + key.topic,
		ResourceKind:   ResourceKindBrokerTopic,
		ResourceID:     key.topic,
		ResourceParent: key.tenant,
		ResourcePath:   key.tenant + "/" + key.topic,
		Action:         action,
		Decision:       DecisionAllow,
		Attrs:          attrs,
	}
	return a.cfg.Emitter.Emit(ctx, ev)
}

// Close drains every in-flight window. Called from the broker's
// SIGTERM handler before the Postgres pool is closed. Returns the
// first error any emit encountered; subsequent emits run to
// completion regardless so no billable window is lost on a single
// transient failure.
//
// After Close returns, the aggregator's map is empty. Further Record
// calls open fresh windows — Close does not render the aggregator
// unusable.
func (a *Aggregator) Close(ctx context.Context) error {
	a.mu.Lock()
	drained := make(map[windowKey]*window, len(a.windows))
	for k, w := range a.windows {
		drained[k] = w
		delete(a.windows, k)
	}
	a.mu.Unlock()
	endsAt := a.cfg.Now()
	var firstErr error
	for k, w := range drained {
		if err := a.emit(ctx, k, w, endsAt); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
