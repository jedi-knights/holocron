package nats_bench_test

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"
)

// Percentile-latency harness for NATS JetStream — direct peer of
// TestLatency_Produce_Network in ./bench. Same sample counts, same
// output shape, so the two logs can be read side-by-side.
//
// Run with the NATS broker already up (scripts/start-nats.sh), then:
//
//	go test ./bench-nats -run TestLatency -v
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

// TestLatency_Produce_Network_NATS measures synchronous JetStream
// Publish latency percentiles — the direct competitor to
// Holocron's TestLatency_Produce_Network.
func TestLatency_Produce_Network_NATS(t *testing.T) {
	for _, size := range payloadSizes {
		t.Run(fmt.Sprintf("%dB", size), func(t *testing.T) {
			js, cleanup := connectJS(t)
			defer cleanup()
			ctx := context.Background()
			payload := make([]byte, size)

			for i := 0; i < warmupSamples; i++ {
				if _, err := js.Publish(ctx, "bench.events", payload); err != nil {
					t.Fatalf("warmup publish: %v", err)
				}
			}

			h := &latencyHistogram{samples: make([]time.Duration, 0, measureSamples)}
			for i := 0; i < measureSamples; i++ {
				start := time.Now()
				if _, err := js.Publish(ctx, "bench.events", payload); err != nil {
					t.Fatalf("publish: %v", err)
				}
				h.record(time.Since(start))
			}
			t.Logf("Produce/Network/NATS/%dB  %s", size, h.report())
		})
	}
}
