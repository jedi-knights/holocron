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
