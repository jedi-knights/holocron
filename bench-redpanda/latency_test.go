package redpanda_bench_test

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Percentile-latency harness for Redpanda — direct peer of
// TestLatency_Produce_Network in ./bench and
// TestLatency_Produce_Network_NATS in ./bench-nats. Same sample
// counts, same output shape, so the three logs can be read
// side-by-side.
//
// Run with the Redpanda broker already up
// (scripts/start-redpanda.sh), then:
//
//	go test ./bench-redpanda -run TestLatency -v
//
// Silently skips when no broker is reachable.

const (
	warmupSamples  = 1_000
	measureSamples = 10_000
)

type latencyHistogram struct{ samples []time.Duration }

func (h *latencyHistogram) record(d time.Duration) { h.samples = append(h.samples, d) }

type latencyReport struct {
	Count               int
	P50, P95, P99, P999 time.Duration
	Max                 time.Duration
}

func (r latencyReport) String() string {
	return fmt.Sprintf("n=%d  p50=%s  p95=%s  p99=%s  p99.9=%s  max=%s",
		r.Count,
		fmtDur(r.P50), fmtDur(r.P95), fmtDur(r.P99), fmtDur(r.P999), fmtDur(r.Max))
}

func (h *latencyHistogram) report() latencyReport {
	sort.Slice(h.samples, func(i, j int) bool { return h.samples[i] < h.samples[j] })
	n := len(h.samples)
	if n == 0 {
		return latencyReport{}
	}
	at := func(q float64) time.Duration { return h.samples[int(float64(n-1)*q)] }
	return latencyReport{
		Count: n,
		P50:   at(0.50),
		P95:   at(0.95),
		P99:   at(0.99),
		P999:  at(0.999),
		Max:   h.samples[n-1],
	}
}

func fmtDur(d time.Duration) string {
	switch {
	case d < time.Microsecond:
		return fmt.Sprintf("%3dns", d.Nanoseconds())
	case d < time.Millisecond:
		return fmt.Sprintf("%6.2fµs", float64(d.Nanoseconds())/float64(time.Microsecond))
	default:
		return fmt.Sprintf("%6.2fms", float64(d.Nanoseconds())/float64(time.Millisecond))
	}
}

// TestLatency_Produce_Network_Redpanda measures synchronous
// ProduceSync latency percentiles — the direct competitor to
// Holocron's TestLatency_Produce_Network and
// TestLatency_Produce_Network_NATS.
func TestLatency_Produce_Network_Redpanda(t *testing.T) {
	for _, size := range payloadSizes {
		t.Run(fmt.Sprintf("%dB", size), func(t *testing.T) {
			cl := connectClient(t)
			defer cl.Close()
			ctx := context.Background()
			payload := make([]byte, size)

			for i := 0; i < warmupSamples; i++ {
				rec := &kgo.Record{Topic: "bench", Value: payload}
				if err := cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
					t.Fatalf("warmup ProduceSync: %v", err)
				}
			}

			h := &latencyHistogram{samples: make([]time.Duration, 0, measureSamples)}
			for i := 0; i < measureSamples; i++ {
				rec := &kgo.Record{Topic: "bench", Value: payload}
				start := time.Now()
				if err := cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
					t.Fatalf("ProduceSync: %v", err)
				}
				h.record(time.Since(start))
			}
			t.Logf("Produce/Network/Redpanda/%dB  %s", size, h.report())
		})
	}
}
