package bench_test

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// Percentile-latency harness. Go's testing.B only reports arithmetic
// mean per operation — useful for throughput but misleading for
// latency-sensitive workloads where tail behavior matters more than
// average. These tests fire a fixed sample count after warmup,
// record per-call latencies, sort them, and report
// p50/p95/p99/p99.9/max.
//
// Run with:
//
//	go test ./bench -run TestLatency -v
//
// Output is pure percentiles to the test log — no throughput number,
// no MB/s. That shape belongs to the Benchmark* suite in this same
// package.
//
// Sample count and warmup are deliberately modest (small enough to
// run in seconds) so the harness is usable as a regression tripwire
// during development, not just as a one-off measurement. Bump
// measureSamples for sharper tails on a canonical hardware target.
const (
	warmupSamples  = 1_000
	measureSamples = 10_000
)

// latencyHistogram collects per-call latencies and reports standard
// percentiles. Zero value is ready to use. Not safe for concurrent
// use — each measurement goroutine owns its own.
type latencyHistogram struct {
	samples []time.Duration
}

func (h *latencyHistogram) record(d time.Duration) {
	h.samples = append(h.samples, d)
}

// report returns a sorted copy and the standard percentile table.
func (h *latencyHistogram) report() latencyReport {
	sort.Slice(h.samples, func(i, j int) bool { return h.samples[i] < h.samples[j] })
	n := len(h.samples)
	if n == 0 {
		return latencyReport{}
	}
	at := func(q float64) time.Duration {
		idx := int(float64(n-1) * q)
		return h.samples[idx]
	}
	return latencyReport{
		Count: n,
		P50:   at(0.50),
		P95:   at(0.95),
		P99:   at(0.99),
		P999:  at(0.999),
		Max:   h.samples[n-1],
	}
}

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

// fmtDur is a short duration format — same precision across the row
// so columns line up in the test log.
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

// TestLatency_Produce_Inproc measures per-call publish latency on
// the embedded broker — no network. Upper-bound latency bar.
func TestLatency_Produce_Inproc(t *testing.T) {
	for _, size := range payloadSizes {
		t.Run(fmt.Sprintf("%dB", size), func(t *testing.T) {
			broker := embed.NewMemory()
			t.Cleanup(func() { _ = broker.Close() })
			if err := broker.CreateTopic(embed.TopicSpec{Name: "lat", PartitionCount: 1}); err != nil {
				t.Fatalf("CreateTopic: %v", err)
			}
			tr := broker.Transport()
			ctx := context.Background()
			part := proto.PartitionRef{Topic: "lat", Index: 0}
			payload := make([]byte, size)

			// Warmup
			for i := 0; i < warmupSamples; i++ {
				if _, err := tr.Publish(ctx, part, proto.Record{Value: payload}); err != nil {
					t.Fatalf("warmup publish: %v", err)
				}
			}

			// Measure
			h := &latencyHistogram{samples: make([]time.Duration, 0, measureSamples)}
			for i := 0; i < measureSamples; i++ {
				start := time.Now()
				if _, err := tr.Publish(ctx, part, proto.Record{Value: payload}); err != nil {
					t.Fatalf("publish: %v", err)
				}
				h.record(time.Since(start))
			}
			t.Logf("Produce/Inproc/%dB   %s", size, h.report())
		})
	}
}

// TestLatency_Produce_Network measures the realistic per-call
// synchronous publish latency over TCP. This is the number anyone
// running Holocron as a separate process actually sees.
func TestLatency_Produce_Network(t *testing.T) {
	for _, size := range payloadSizes {
		t.Run(fmt.Sprintf("%dB", size), func(t *testing.T) {
			broker := embed.NewMemory()
			t.Cleanup(func() { _ = broker.Close() })
			addr, err := broker.Listen("127.0.0.1:0")
			if err != nil {
				t.Fatalf("Listen: %v", err)
			}
			tr, err := holocronnet.Dial(addr)
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			t.Cleanup(func() { _ = tr.Close() })
			ctx := context.Background()
			if err := tr.CreateTopic(ctx, sdk.TopicSpec{Name: "lat", PartitionCount: 1}); err != nil {
				t.Fatalf("CreateTopic: %v", err)
			}
			part := proto.PartitionRef{Topic: "lat", Index: 0}
			payload := make([]byte, size)

			for i := 0; i < warmupSamples; i++ {
				if _, err := tr.Publish(ctx, part, proto.Record{Value: payload}); err != nil {
					t.Fatalf("warmup publish: %v", err)
				}
			}

			h := &latencyHistogram{samples: make([]time.Duration, 0, measureSamples)}
			for i := 0; i < measureSamples; i++ {
				start := time.Now()
				if _, err := tr.Publish(ctx, part, proto.Record{Value: payload}); err != nil {
					t.Fatalf("publish: %v", err)
				}
				h.record(time.Since(start))
			}
			t.Logf("Produce/Network/%dB  %s", size, h.report())
		})
	}
}

// TestLatency_ProduceBatch_Network measures per-call latency for
// PublishBatch of 100 records. Divides the batch cost by 100 so
// the number is per-record, comparable to the single-record rows.
func TestLatency_ProduceBatch_Network(t *testing.T) {
	const batchSize = 100
	for _, size := range payloadSizes {
		t.Run(fmt.Sprintf("%dB", size), func(t *testing.T) {
			broker := embed.NewMemory()
			t.Cleanup(func() { _ = broker.Close() })
			addr, err := broker.Listen("127.0.0.1:0")
			if err != nil {
				t.Fatalf("Listen: %v", err)
			}
			tr, err := holocronnet.Dial(addr)
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			t.Cleanup(func() { _ = tr.Close() })
			ctx := context.Background()
			if err := tr.CreateTopic(ctx, sdk.TopicSpec{Name: "lat", PartitionCount: 1}); err != nil {
				t.Fatalf("CreateTopic: %v", err)
			}
			part := proto.PartitionRef{Topic: "lat", Index: 0}
			payload := make([]byte, size)
			batch := make([]proto.Record, batchSize)
			for i := range batch {
				batch[i] = proto.Record{Value: payload}
			}

			// Warmup: fewer batches since each is 100 records.
			for i := 0; i < warmupSamples/batchSize; i++ {
				if _, err := tr.PublishBatch(ctx, part, batch); err != nil {
					t.Fatalf("warmup batch: %v", err)
				}
			}

			// Measure fewer iterations because each is a batch; same
			// order of magnitude of records exercised.
			const batchIters = measureSamples / batchSize
			h := &latencyHistogram{samples: make([]time.Duration, 0, batchIters)}
			for i := 0; i < batchIters; i++ {
				start := time.Now()
				if _, err := tr.PublishBatch(ctx, part, batch); err != nil {
					t.Fatalf("batch publish: %v", err)
				}
				h.record(time.Since(start))
			}
			t.Logf("ProduceBatch(100)/Network/%dB  %s", size, h.report())
		})
	}
}
