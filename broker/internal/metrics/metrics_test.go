package metrics

import (
	"bytes"
	"strings"
	"testing"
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
