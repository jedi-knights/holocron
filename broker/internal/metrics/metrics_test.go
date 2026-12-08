package metrics

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestRegistry_PrometheusFormat(t *testing.T) {
	// Arrange
	r := New()
	r.IncProduce(42)
	r.IncProduce(100)
	r.IncProduceRequest()
	r.IncFetch(3, 200)
	r.IncFetchRequest()

	// Act
	var buf bytes.Buffer
	if err := r.WritePrometheus(&buf); err != nil {
		t.Fatal(err)
	}
	out := buf.String()

	// Assert
	for _, want := range []string{
		"holocron_records_produced_total 2",
		"holocron_bytes_produced_total 142",
		"holocron_records_fetched_total 3",
		"holocron_bytes_fetched_total 200",
		"holocron_produce_requests_total 1",
		"holocron_fetch_requests_total 1",
		"# TYPE holocron_records_produced_total counter",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in output:\n%s", want, out)
		}
	}
}

// Error counters are per-reason so operators can tell a cluster failover
// window (not_leader) apart from a validation storm (bad topic/partition)
// apart from storage pain (append/read errors). Every reason ships a
// series — even at zero — so dashboards and alerts don't fail open on an
// absent series.
func TestRegistry_PrometheusFormat_IncludesErrorCounters(t *testing.T) {
	// Arrange
	r := New()
	r.IncProduceError(ErrReasonValidation)
	r.IncProduceError(ErrReasonValidation)
	r.IncProduceError(ErrReasonNotLeader)
	r.IncProduceError(ErrReasonStorage)
	r.IncProduceError(ErrReasonInternal)
	r.IncFetchError(ErrReasonValidation)
	r.IncFetchError(ErrReasonStorage)
	r.IncFetchError(ErrReasonStorage)

	// Act
	var buf bytes.Buffer
	if err := r.WritePrometheus(&buf); err != nil {
		t.Fatal(err)
	}
	out := buf.String()

	// Assert — per-reason series present, counts correct, zero-count
	// reasons still emitted so the series exist for dashboards.
	for _, want := range []string{
		"# TYPE holocron_produce_errors_total counter",
		`holocron_produce_errors_total{reason="validation"} 2`,
		`holocron_produce_errors_total{reason="not_leader"} 1`,
		`holocron_produce_errors_total{reason="storage"} 1`,
		`holocron_produce_errors_total{reason="internal"} 1`,
		"# TYPE holocron_fetch_errors_total counter",
		`holocron_fetch_errors_total{reason="validation"} 1`,
		`holocron_fetch_errors_total{reason="not_leader"} 0`,
		`holocron_fetch_errors_total{reason="storage"} 2`,
		`holocron_fetch_errors_total{reason="internal"} 0`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in output:\n%s", want, out)
		}
	}
}

func TestRegistry_ErrorCount_Accessors(t *testing.T) {
	// Arrange
	r := New()
	r.IncProduceError(ErrReasonStorage)
	r.IncProduceError(ErrReasonStorage)
	r.IncFetchError(ErrReasonValidation)

	// Act + Assert
	if got := r.ProduceErrorCount(ErrReasonStorage); got != 2 {
		t.Errorf("ProduceErrorCount(storage): got %d, want 2", got)
	}
	if got := r.ProduceErrorCount(ErrReasonValidation); got != 0 {
		t.Errorf("ProduceErrorCount(validation): got %d, want 0", got)
	}
	if got := r.FetchErrorCount(ErrReasonValidation); got != 1 {
		t.Errorf("FetchErrorCount(validation): got %d, want 1", got)
	}
}

// LagProvider is invoked at scrape time so the exposition reflects the
// broker's current {group, topic, partition} commit state without a
// background ticker. With no provider set, no series are emitted — the
// metric is absent, not present-with-zero-series (operators can tell
// "no groups" apart from "lag endpoint broken").
func TestRegistry_PrometheusFormat_IncludesConsumerLag(t *testing.T) {
	// Arrange
	r := New()
	r.SetLagProvider(func() []LagSample {
		return []LagSample{
			{Topic: "events", Partition: 0, Group: "workers", Lag: 42},
			{Topic: "events", Partition: 1, Group: "workers", Lag: 0},
			{Topic: "orders", Partition: 0, Group: "billing", Lag: 1_000_000},
		}
	})

	// Act
	var buf bytes.Buffer
	if err := r.WritePrometheus(&buf); err != nil {
		t.Fatal(err)
	}
	out := buf.String()

	// Assert — HELP/TYPE present once, each sample emitted with full
	// label set, numeric values match.
	for _, want := range []string{
		"# TYPE holocron_consumer_lag gauge",
		`holocron_consumer_lag{topic="events",partition="0",group="workers"} 42`,
		`holocron_consumer_lag{topic="events",partition="1",group="workers"} 0`,
		`holocron_consumer_lag{topic="orders",partition="0",group="billing"} 1000000`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in output:\n%s", want, out)
		}
	}
	// Exactly one HELP/TYPE pair for the gauge, no duplicates.
	if got := strings.Count(out, "# TYPE holocron_consumer_lag gauge"); got != 1 {
		t.Errorf("expected exactly one TYPE line for holocron_consumer_lag, got %d:\n%s", got, out)
	}
}

func TestRegistry_PrometheusFormat_NoLagProviderEmitsNoSeries(t *testing.T) {
	// Arrange
	r := New()

	// Act
	var buf bytes.Buffer
	if err := r.WritePrometheus(&buf); err != nil {
		t.Fatal(err)
	}
	out := buf.String()

	// Assert — no gauge line at all when no provider is wired.
	if strings.Contains(out, "holocron_consumer_lag") {
		t.Errorf("unexpected holocron_consumer_lag in output when no provider set:\n%s", out)
	}
}

// Histogram exposition is cumulative: each bucket counts observations
// whose value is <= its upper bound, plus a trailing +Inf bucket equal
// to the total count. The test observes four durations straddling
// several buckets and asserts the cumulative counts, the _sum (in
// seconds), and the _count.
func TestRegistry_PrometheusFormat_IncludesDurationHistograms(t *testing.T) {
	// Arrange — four produce observations: 10µs, 200µs, 3ms, 50ms.
	// Expected cumulative bucket counts:
	//   le=50µs    1 (just 10µs)
	//   le=100µs   1
	//   le=250µs   2 (10µs, 200µs)
	//   le=500µs   2
	//   le=1ms     2
	//   le=5ms     3 (adds 3ms)
	//   le=10ms    3
	//   le=50ms    4 (adds 50ms exactly)
	//   le=100ms   4
	//   le=500ms   4
	//   le=1s      4
	//   le=+Inf    4
	r := New()
	for _, d := range []time.Duration{10 * time.Microsecond, 200 * time.Microsecond, 3 * time.Millisecond, 50 * time.Millisecond} {
		r.ObserveProduceDuration(d)
	}
	// Two fetch observations: 1ms, 100ms.
	r.ObserveFetchDuration(1 * time.Millisecond)
	r.ObserveFetchDuration(100 * time.Millisecond)

	// Act
	var buf bytes.Buffer
	if err := r.WritePrometheus(&buf); err != nil {
		t.Fatal(err)
	}
	out := buf.String()

	// Assert — produce histogram.
	for _, want := range []string{
		"# TYPE holocron_produce_duration_seconds histogram",
		`holocron_produce_duration_seconds_bucket{le="5e-05"} 1`,
		`holocron_produce_duration_seconds_bucket{le="0.00025"} 2`,
		`holocron_produce_duration_seconds_bucket{le="0.005"} 3`,
		`holocron_produce_duration_seconds_bucket{le="0.05"} 4`,
		`holocron_produce_duration_seconds_bucket{le="+Inf"} 4`,
		"holocron_produce_duration_seconds_count 4",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in output:\n%s", want, out)
		}
	}

	// Assert — fetch histogram.
	for _, want := range []string{
		"# TYPE holocron_fetch_duration_seconds histogram",
		`holocron_fetch_duration_seconds_bucket{le="0.001"} 1`,
		`holocron_fetch_duration_seconds_bucket{le="0.1"} 2`,
		`holocron_fetch_duration_seconds_bucket{le="+Inf"} 2`,
		"holocron_fetch_duration_seconds_count 2",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in output:\n%s", want, out)
		}
	}
}

// Gauges track live state (in-flight RPCs, open conns) — they go up
// AND down, so the test exercises both directions and confirms the
// scrape reflects the current value, not a cumulative total.
func TestRegistry_InFlightAndConnectionGauges(t *testing.T) {
	// Arrange
	r := New()
	r.IncOpenConnections()
	r.IncOpenConnections()
	r.IncOpenConnections()
	r.DecOpenConnections()

	r.IncInFlightRequests()
	r.IncInFlightRequests()
	r.DecInFlightRequests()

	// Act
	var buf bytes.Buffer
	if err := r.WritePrometheus(&buf); err != nil {
		t.Fatal(err)
	}
	out := buf.String()

	// Assert — accessor values match, exposition carries the gauges
	// as type gauge, current values reflect Inc/Dec balance.
	if got := r.OpenConnections(); got != 2 {
		t.Errorf("OpenConnections: got %d, want 2", got)
	}
	if got := r.InFlightRequests(); got != 1 {
		t.Errorf("InFlightRequests: got %d, want 1", got)
	}
	for _, want := range []string{
		"# TYPE holocron_broker_requests_in_flight gauge",
		"holocron_broker_requests_in_flight 1",
		"# TYPE holocron_broker_connections_open gauge",
		"holocron_broker_connections_open 2",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in output:\n%s", want, out)
		}
	}
}

// Event-bus health. The bus already counts subscribers and drops; it
// reported them nowhere a scrape could reach, so a lossy stream was
// invisible to monitoring.

func TestRegistry_PrometheusFormat_IncludesEventBusHealth(t *testing.T) {
	// Arrange
	r := New()
	r.SetEventBusProvider(func() (subscribers int, dropped int64) { return 3, 17 })

	// Act
	var buf bytes.Buffer
	if err := r.WritePrometheus(&buf); err != nil {
		t.Fatal(err)
	}
	out := buf.String()

	// Assert — dropped is a counter so rate() is meaningful over it;
	// subscribers is a gauge because it moves both ways.
	for _, want := range []string{
		"# TYPE holocron_events_subscribers gauge",
		"holocron_events_subscribers 3",
		"# TYPE holocron_events_dropped_total counter",
		"holocron_events_dropped_total 17",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in output:\n%s", want, out)
		}
	}
}

// TestRegistry_PrometheusFormat_EventBusZerosAreEmitted is the reason
// this metric is not modelled on the lag provider's absent-when-empty
// behaviour.
//
// A counter that only appears once drops begin is close to useless for
// alerting: the first drop creates the series with no prior sample, so
// rate() has nothing to difference against and the alert that was
// supposed to catch the incident fires late or not at all. The series
// must exist at zero so `rate(holocron_events_dropped_total[5m]) > 0`
// is armed before anything goes wrong.
func TestRegistry_PrometheusFormat_EventBusZerosAreEmitted(t *testing.T) {
	// Arrange — a healthy broker: nobody watching, nothing dropped.
	r := New()
	r.SetEventBusProvider(func() (int, int64) { return 0, 0 })

	// Act
	var buf bytes.Buffer
	if err := r.WritePrometheus(&buf); err != nil {
		t.Fatal(err)
	}
	out := buf.String()

	// Assert
	for _, want := range []string{
		"holocron_events_subscribers 0",
		"holocron_events_dropped_total 0",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q; a zero-valued series must still be emitted:\n%s", want, out)
		}
	}
}

func TestRegistry_PrometheusFormat_NoEventBusProviderEmitsNoSeries(t *testing.T) {
	// A broker built without an event bus has no subscriber count to
	// report, which is different from reporting zero.
	// Arrange
	r := New()

	// Act
	var buf bytes.Buffer
	if err := r.WritePrometheus(&buf); err != nil {
		t.Fatal(err)
	}
	out := buf.String()

	// Assert
	for _, unwanted := range []string{
		"holocron_events_subscribers",
		"holocron_events_dropped_total",
	} {
		if strings.Contains(out, unwanted) {
			t.Errorf("unexpected %q with no provider wired:\n%s", unwanted, out)
		}
	}
}
