package redpanda_bench_test

import (
	"context"
	"encoding/binary"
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

// End-to-end ping-pong uses smaller counts — each iteration pays a
// publish RTT and a consume push, so the full 11K sample shape of
// the sync-publish harness would take minutes.
const (
	e2eWarmupSamples  = 100
	e2eMeasureSamples = 1_000
)

// TestLatency_EndToEnd_Network_Redpanda measures end-to-end latency
// on Redpanda via franz-go: producer stamps time.Now() into the first
// 8 bytes of Value, consumer decodes it on receipt, test records
// time.Since(stamp). Ping-pong — one publish, wait for the consumer
// to see it, record, next publish.
//
// Uses a separate reader client with ConsumeTopics("bench") and
// ConsumeResetOffset(NewOffset().AtEnd()) so the consumer only sees
// records produced after it joined.
//
// ImportantPerfTunable: Redpanda's broker-side fetch.max.wait.ms
// defaults to 500 ms. For ping-pong we override via FetchMaxWait so
// each fetch returns as soon as a record is available (otherwise the
// consumer waits ~500 ms per iteration between the publish and the
// push, flooring p50 near 500 ms).
func TestLatency_EndToEnd_Network_Redpanda(t *testing.T) {
	for _, size := range payloadSizes {
		t.Run(fmt.Sprintf("%dB", size), func(t *testing.T) {
			prodCl := connectClient(t)
			defer prodCl.Close()
			rdCl, err := kgo.NewClient(
				kgo.SeedBrokers(brokers()...),
				kgo.ConsumeTopics("bench"),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
				// FetchMinBytes=1 makes the broker respond as soon
				// as a record is available; FetchMaxWait is the
				// long-poll ceiling (franz-go clamps anything
				// below 10 ms).
				kgo.FetchMinBytes(1),
				kgo.FetchMaxWait(100*time.Millisecond),
			)
			if err != nil {
				t.Skipf("no Redpanda broker: %v", err)
			}
			defer rdCl.Close()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			msgCh := make(chan *kgo.Record, 1)
			go func() {
				for {
					fetches := rdCl.PollFetches(ctx)
					if ctx.Err() != nil {
						return
					}
					if errs := fetches.Errors(); len(errs) > 0 {
						for _, e := range errs {
							if ctx.Err() == nil {
								t.Errorf("PollFetches: %v", e.Err)
							}
						}
						return
					}
					fetches.EachRecord(func(rec *kgo.Record) {
						select {
						case msgCh <- rec:
						case <-ctx.Done():
						}
					})
				}
			}()

			// Give the reader a moment to establish its fetch loop
			// before the first publish so record 0 isn't produced
			// into a cold pump that later discards it with "at end"
			// semantics.
			time.Sleep(50 * time.Millisecond)

			total := e2eWarmupSamples + e2eMeasureSamples
			latencies := make([]time.Duration, 0, total)
			payload := make([]byte, size)
			for i := 0; i < total; i++ {
				binary.BigEndian.PutUint64(payload[:8], uint64(time.Now().UnixNano()))
				rec := &kgo.Record{Topic: "bench", Value: payload}
				if err := prodCl.ProduceSync(ctx, rec).FirstErr(); err != nil {
					t.Fatalf("publish %d: %v", i, err)
				}
				select {
				case m := <-msgCh:
					stampNs := int64(binary.BigEndian.Uint64(m.Value[:8]))
					latencies = append(latencies, time.Since(time.Unix(0, stampNs)))
				case <-time.After(5 * time.Second):
					t.Fatalf("consumer stalled waiting for record %d", i)
				}
			}

			h := &latencyHistogram{samples: latencies[e2eWarmupSamples:]}
			t.Logf("EndToEnd/Network/Redpanda/%dB  %s", size, h.report())
		})
	}
}
