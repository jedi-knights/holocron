// Package metrics holds the broker's runtime counters and exposes them
// in Prometheus text format. No external dependency — the format is
// stable enough to write by hand and keep the broker's runtime narrow.
package metrics

import (
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// LagSample is one (group, topic, partition) → lag reading, where
// lag is high_water − committed_offset. Emitted by the broker's
// LagProvider at scrape time.
type LagSample struct {
	Topic     string
	Partition int32
	Group     string
	Lag       int64
}

// LagProvider computes consumer-lag samples at scrape time. The broker
// wires one of these during construction; the metrics Registry calls
// it from WritePrometheus so series reflect the moment of the scrape
// without the broker having to run a background ticker.
type LagProvider func() []LagSample

// SetLagProvider installs the scrape-time lag source. Pass nil to
// disable; with no provider wired, holocron_consumer_lag is absent
// from the exposition so operators can tell "no groups" (metric
// missing) apart from "endpoint broken" (scrape fails entirely).
func (r *Registry) SetLagProvider(fn LagProvider) {
	r.lagMu.Lock()
	defer r.lagMu.Unlock()
	r.lagProvider = fn
}

func (r *Registry) loadLagProvider() LagProvider {
	r.lagMu.RLock()
	defer r.lagMu.RUnlock()
	return r.lagProvider
}

// EventBusProvider reports the lifecycle event bus's current health at
// scrape time: how many SSE subscribers are attached, and how many
// events the bus has dropped because a subscriber fell behind.
type EventBusProvider func() (subscribers int, dropped int64)

// SetEventBusProvider installs the scrape-time event-bus source. Pass
// nil to disable; with no provider wired both series are absent, which
// is how an operator tells "this broker has no event bus" from "the bus
// is healthy and idle".
//
// When a provider IS wired, both series are emitted unconditionally —
// including zeros. See WritePrometheus for why that matters.
func (r *Registry) SetEventBusProvider(fn EventBusProvider) {
	r.eventBusMu.Lock()
	defer r.eventBusMu.Unlock()
	r.eventBusProvider = fn
}

func (r *Registry) loadEventBusProvider() EventBusProvider {
	r.eventBusMu.RLock()
	defer r.eventBusMu.RUnlock()
	return r.eventBusProvider
}

// numLatencyBuckets is the count of upper bounds in latencyBuckets.
// Kept as a const so the histogram's atomic array can be inline.
const numLatencyBuckets = 11

// latencyBuckets are the histogram's upper bounds in seconds. Chosen
// for Holocron's typical workload: in-process Publish is tens of
// nanoseconds; network Publish at 1 KiB is ~30 µs; batched produces
// at 100 KiB can hit a few ms. The default Prometheus buckets
// (0.005 s–10 s) start too coarse — most observations would land in
// the first bucket and operators would lose all signal.
var latencyBuckets = [numLatencyBuckets]float64{
	50e-6, 100e-6, 250e-6, 500e-6,
	1e-3, 5e-3, 10e-3, 50e-3, 100e-3, 500e-3, 1.0,
}

// histogram is a lock-free bucketed observer. Each bucket counts
// observations whose value is <= its upper bound (Prometheus cumulative
// convention), so Observe increments every bucket at or above the
// observed value. Bucket count is small, so the loop is cheap.
type histogram struct {
	counts [numLatencyBuckets]atomic.Int64
	sumNs  atomic.Int64
	count  atomic.Int64
}

// observe records one duration. sum is stored as nanoseconds (int64)
// and rendered as seconds at exposition time so the hot path avoids
// float64 atomics (which Go doesn't offer natively).
func (h *histogram) observe(d time.Duration) {
	sec := d.Seconds()
	h.count.Add(1)
	h.sumNs.Add(d.Nanoseconds())
	for i, b := range latencyBuckets {
		if sec <= b {
			h.counts[i].Add(1)
		}
	}
}

// ErrorReason categorizes a failed RPC so operators can tell a cluster
// failover window (not_leader) apart from a validation storm apart from
// storage pain. The set is fixed and small — every reason ships a
// Prometheus series even at zero so dashboards and alerts don't fail
// open on an absent series.
type ErrorReason uint8

const (
	// ErrReasonValidation — the request shape failed pre-flight checks
	// (unknown topic, partition out of range, etc.).
	ErrReasonValidation ErrorReason = iota
	// ErrReasonNotLeader — a clustered broker received a write while it
	// was a follower. Expected during leader-election windows.
	ErrReasonNotLeader
	// ErrReasonStorage — the underlying store refused the append or read.
	ErrReasonStorage
	// ErrReasonInternal — everything else (cluster Apply error, context
	// cancellation during fan-out, etc.). A sustained rate here means
	// read the logs.
	ErrReasonInternal
)

// errorCounters holds the fixed per-reason counters for one RPC family.
type errorCounters struct {
	validation atomic.Int64
	notLeader  atomic.Int64
	storage    atomic.Int64
	internal   atomic.Int64
}

func (c *errorCounters) inc(r ErrorReason) {
	switch r {
	case ErrReasonValidation:
		c.validation.Add(1)
	case ErrReasonNotLeader:
		c.notLeader.Add(1)
	case ErrReasonStorage:
		c.storage.Add(1)
	case ErrReasonInternal:
		c.internal.Add(1)
	}
}

func (c *errorCounters) load(r ErrorReason) int64 {
	switch r {
	case ErrReasonValidation:
		return c.validation.Load()
	case ErrReasonNotLeader:
		return c.notLeader.Load()
	case ErrReasonStorage:
		return c.storage.Load()
	case ErrReasonInternal:
		return c.internal.Load()
	}
	return 0
}

// Registry holds the broker's counters. Zero value is ready to use.
type Registry struct {
	RecordsProduced atomic.Int64
	RecordsFetched  atomic.Int64
	ProduceRequests atomic.Int64
	FetchRequests   atomic.Int64
	BytesProduced   atomic.Int64
	BytesFetched    atomic.Int64

	// inFlightRequests is the current count of dispatched RPC
	// handlers that have not yet produced their response frame.
	// Exposes the multiplexing surface: one connection carrying N
	// in-flight calls produces N here, regardless of how many TCP
	// conns are open. Fluctuates at request granularity so a
	// Prometheus gauge is the right shape.
	inFlightRequests atomic.Int64

	// openConnections is the current count of accepted-but-not-yet-
	// closed wire TCP connections. Pair with inFlightRequests to
	// see whether N clients each hold 1 call, or 1 client holds N.
	openConnections atomic.Int64

	// connectionsAccepted / connectionsClosed are the monotonic
	// lifetime totals behind openConnections, which as a gauge cannot
	// show churn: a broker that accepted and dropped ten thousand
	// connections in a second looks identical to an idle one. The
	// invariant open == accepted - closed holds by construction, since
	// both are maintained by the Inc/Dec pair below.
	connectionsAccepted atomic.Uint64
	connectionsClosed   atomic.Uint64

	produceErrors  errorCounters
	fetchErrors    errorCounters
	fsmApplyErrors errorCounters

	produceDuration histogram
	fetchDuration   histogram

	lagMu       sync.RWMutex
	lagProvider LagProvider

	eventBusMu       sync.RWMutex
	eventBusProvider EventBusProvider
}

// New returns a fresh Registry. Equivalent to &Registry{}; provided so
// callers can write `metrics.New()` next to other constructors.
func New() *Registry { return &Registry{} }

// IncProduce records one record produced of the given byte size.
func (r *Registry) IncProduce(bodyBytes int64) {
	r.RecordsProduced.Add(1)
	r.BytesProduced.Add(bodyBytes)
}

// IncProduceRequest records one ProduceRequest RPC.
func (r *Registry) IncProduceRequest() {
	r.ProduceRequests.Add(1)
}

// IncProduceError records one failed Produce/ProduceBatch RPC.
func (r *Registry) IncProduceError(reason ErrorReason) {
	r.produceErrors.inc(reason)
}

// IncFetch records `count` records returned with a total of `bytes` bytes.
func (r *Registry) IncFetch(count, bodyBytes int64) {
	r.RecordsFetched.Add(count)
	r.BytesFetched.Add(bodyBytes)
}

// IncFetchRequest records one FetchRequest RPC.
func (r *Registry) IncFetchRequest() {
	r.FetchRequests.Add(1)
}

// IncFetchError records one failed Fetch RPC.
func (r *Registry) IncFetchError(reason ErrorReason) {
	r.fetchErrors.inc(reason)
}

// IncFSMApplyError records one FSM-apply failure. Called by the
// cluster FSM when a Raft-committed command fails locally (typically
// a storage error inside applyAppend). On followers this error is
// silently dropped by raft — the counter is the only surface that
// reveals the condition to operators, and the only signal an
// external repair mechanism can hook into.
func (r *Registry) IncFSMApplyError(reason ErrorReason) {
	r.fsmApplyErrors.inc(reason)
}

// ObserveProduceDuration records one Publish/ProduceBatch handler
// duration. Includes validation-failure paths so the histogram
// reflects every invocation of the handler, not only successes.
func (r *Registry) ObserveProduceDuration(d time.Duration) {
	r.produceDuration.observe(d)
}

// ObserveFetchDuration mirrors ObserveProduceDuration for Fetch.
func (r *Registry) ObserveFetchDuration(d time.Duration) {
	r.fetchDuration.observe(d)
}

// ProduceErrorCount returns the current count of produce errors for a
// given reason. Intended for tests and in-process introspection; the
// Prometheus exposition is the primary consumer in production.
func (r *Registry) ProduceErrorCount(reason ErrorReason) int64 {
	return r.produceErrors.load(reason)
}

// FSMApplyErrorCount returns the current count of FSM-apply failures
// for a given reason. Primary surface is the Prometheus exposition
// (holocron_fsm_apply_errors_total); this accessor is for tests and
// in-process introspection.
func (r *Registry) FSMApplyErrorCount(reason ErrorReason) int64 {
	return r.fsmApplyErrors.load(reason)
}

// FetchErrorCount mirrors ProduceErrorCount for fetch-path failures.
func (r *Registry) FetchErrorCount(reason ErrorReason) int64 {
	return r.fetchErrors.load(reason)
}

// IncInFlightRequests records one request entering dispatch. Pair
// with DecInFlightRequests via defer so the counter balances on
// every return path.
func (r *Registry) IncInFlightRequests() { r.inFlightRequests.Add(1) }

// DecInFlightRequests records one request leaving dispatch.
func (r *Registry) DecInFlightRequests() { r.inFlightRequests.Add(-1) }

// InFlightRequests returns the current in-flight count. Primary
// surface is the Prometheus exposition; this accessor is for tests.
func (r *Registry) InFlightRequests() int64 { return r.inFlightRequests.Load() }

// IncOpenConnections records one accepted wire conn. Pair with
// DecOpenConnections via defer.
func (r *Registry) IncOpenConnections() {
	r.openConnections.Add(1)
	r.connectionsAccepted.Add(1)
}

// DecOpenConnections records one closed wire conn.
func (r *Registry) DecOpenConnections() {
	r.openConnections.Add(-1)
	r.connectionsClosed.Add(1)
}

// ConnectionTotals returns the lifetime accepted and closed counts.
// Callers wanting per-window churn difference two reads; the counters
// are monotonic so a missed read loses resolution, never events.
func (r *Registry) ConnectionTotals() (accepted, closed uint64) {
	// Read accepted first. Both counters only rise, so this ordering
	// can momentarily under-report accepted relative to closed but
	// never the reverse — a transiently negative "open" derived from
	// the pair would be far more confusing than a transiently low one.
	accepted = r.connectionsAccepted.Load()
	closed = r.connectionsClosed.Load()
	return accepted, closed
}

// OpenConnections returns the current open-conn count. Primary
// surface is the Prometheus exposition; this accessor is for tests.
func (r *Registry) OpenConnections() int64 { return r.openConnections.Load() }

// reasonLabels enumerates every reason in a deterministic order so
// exposition is stable across scrapes. Order is the iota order.
var reasonLabels = [...]struct {
	reason ErrorReason
	label  string
}{
	{ErrReasonValidation, "validation"},
	{ErrReasonNotLeader, "not_leader"},
	{ErrReasonStorage, "storage"},
	{ErrReasonInternal, "internal"},
}

// WritePrometheus emits the registry in Prometheus text format. Output
// is deterministic for a given snapshot of counters; intended for
// scrapes (HTTP GET /metrics).
func (r *Registry) WritePrometheus(w io.Writer) error {
	entries := []struct {
		name string
		help string
		val  int64
	}{
		{"holocron_records_produced_total", "Total records appended via Publish or ProduceBatch.", r.RecordsProduced.Load()},
		{"holocron_records_fetched_total", "Total records returned by Fetch.", r.RecordsFetched.Load()},
		{"holocron_produce_requests_total", "Total Produce + ProduceBatch RPCs handled.", r.ProduceRequests.Load()},
		{"holocron_fetch_requests_total", "Total Fetch RPCs handled.", r.FetchRequests.Load()},
		{"holocron_bytes_produced_total", "Total record-value bytes accepted by the broker.", r.BytesProduced.Load()},
		{"holocron_bytes_fetched_total", "Total record-value bytes served by the broker.", r.BytesFetched.Load()},
	}
	for _, e := range entries {
		if _, err := fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %d\n",
			e.name, e.help, e.name, e.name, e.val); err != nil {
			return err
		}
	}
	if err := writeLabeledCounter(w,
		"holocron_produce_errors_total",
		"Total failed Produce + ProduceBatch RPCs by reason.",
		&r.produceErrors); err != nil {
		return err
	}
	if err := writeLabeledCounter(w,
		"holocron_fetch_errors_total",
		"Total failed Fetch RPCs by reason.",
		&r.fetchErrors); err != nil {
		return err
	}
	if err := writeLabeledCounter(w,
		"holocron_fsm_apply_errors_total",
		"Total Raft-committed commands that failed to apply locally, by reason. Non-zero on a follower means the follower's local state has diverged from the committed log — raft does not retry Apply.",
		&r.fsmApplyErrors); err != nil {
		return err
	}
	if err := writeHistogram(w,
		"holocron_produce_duration_seconds",
		"Publish + ProduceBatch handler duration.",
		&r.produceDuration); err != nil {
		return err
	}
	if err := writeHistogram(w,
		"holocron_fetch_duration_seconds",
		"Fetch handler duration.",
		&r.fetchDuration); err != nil {
		return err
	}
	if err := writeInt64Gauge(w,
		"holocron_broker_requests_in_flight",
		"Current count of RPC handlers that have been dispatched but have not yet produced a response frame. Reflects multiplexed in-flight calls across all connections.",
		r.inFlightRequests.Load()); err != nil {
		return err
	}
	if err := writeInt64Gauge(w,
		"holocron_broker_connections_open",
		"Current count of accepted-but-not-yet-closed wire TCP connections.",
		r.openConnections.Load()); err != nil {
		return err
	}
	if err := writeUint64Counter(w,
		"holocron_broker_connections_accepted_total",
		"Total wire TCP connections accepted since this broker started.",
		r.connectionsAccepted.Load()); err != nil {
		return err
	}
	if err := writeUint64Counter(w,
		"holocron_broker_connections_closed_total",
		"Total wire TCP connections closed since this broker started.",
		r.connectionsClosed.Load()); err != nil {
		return err
	}
	if fn := r.loadLagProvider(); fn != nil {
		if err := writeLagGauge(w, fn()); err != nil {
			return err
		}
	}
	// Both series are emitted even when zero, deliberately unlike the
	// lag gauge above. A counter that first appears when drops begin
	// is nearly useless for alerting: the first drop creates the series
	// with no prior sample, so rate() has nothing to difference against
	// and the alert meant to catch the incident fires late or not at
	// all. Emitting zero keeps
	// `rate(holocron_events_dropped_total[5m]) > 0` armed in advance.
	if fn := r.loadEventBusProvider(); fn != nil {
		subscribers, dropped := fn()
		if err := writeInt64Gauge(w,
			"holocron_events_subscribers",
			"Current count of subscribers attached to the lifecycle event bus (one per open /events SSE stream).",
			int64(subscribers)); err != nil {
			return err
		}
		if err := writeUint64Counter(w,
			"holocron_events_dropped_total",
			"Total lifecycle events dropped because a subscriber's buffer was full. The bus is lossy by design; a non-zero rate means watchers are missing events and should re-read state rather than trust the stream.",
			uint64(dropped)); err != nil {
			return err
		}
	}
	return nil
}

func writeInt64Gauge(w io.Writer, name, help string, v int64) error {
	_, err := fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n",
		name, help, name, name, v)
	return err
}

// writeUint64Counter emits a monotonic counter. Distinct from
// writeInt64Gauge only in the TYPE line, which is what tells Prometheus
// rate() is meaningful over this series.
func writeUint64Counter(w io.Writer, name, help string, v uint64) error {
	_, err := fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %d\n",
		name, help, name, name, v)
	return err
}

func writeLagGauge(w io.Writer, samples []LagSample) error {
	const name = "holocron_consumer_lag"
	if _, err := fmt.Fprintf(w,
		"# HELP %s Consumer group lag (high_water − committed_offset) per (topic, partition, group).\n# TYPE %s gauge\n",
		name, name); err != nil {
		return err
	}
	for _, s := range samples {
		if _, err := fmt.Fprintf(w, "%s{topic=%q,partition=\"%d\",group=%q} %d\n",
			name, s.Topic, s.Partition, s.Group, s.Lag); err != nil {
			return err
		}
	}
	return nil
}

func writeHistogram(w io.Writer, name, help string, h *histogram) error {
	if _, err := fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s histogram\n", name, help, name); err != nil {
		return err
	}
	for i, b := range latencyBuckets {
		if _, err := fmt.Fprintf(w, "%s_bucket{le=\"%g\"} %d\n", name, b, h.counts[i].Load()); err != nil {
			return err
		}
	}
	total := h.count.Load()
	if _, err := fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n", name, total); err != nil {
		return err
	}
	// sum is stored as nanoseconds; render as seconds with enough
	// precision to recover microsecond-scale aggregates.
	if _, err := fmt.Fprintf(w, "%s_sum %.9f\n", name, float64(h.sumNs.Load())/1e9); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "%s_count %d\n", name, total); err != nil {
		return err
	}
	return nil
}

func writeLabeledCounter(w io.Writer, name, help string, c *errorCounters) error {
	if _, err := fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n", name, help, name); err != nil {
		return err
	}
	for _, rl := range reasonLabels {
		if _, err := fmt.Fprintf(w, "%s{reason=%q} %d\n", name, rl.label, c.load(rl.reason)); err != nil {
			return err
		}
	}
	return nil
}
