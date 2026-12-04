package bench_test

import (
	"context"
	"encoding/binary"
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

	// End-to-end ping-pong uses smaller counts — each iteration pays
	// publish + fetch RTT, so 1000 samples is already a ~10 s run on
	// a local loopback. Tails sharpen with more samples on a canonical
	// hardware target.
	e2eWarmupSamples  = 100
	e2eMeasureSamples = 1_000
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

// End-to-end latency: produce-timestamp → consume-observe-timestamp.
// Ping-pong shape: the test goroutine publishes one record with the
// current time stamped into the first 8 bytes of Value, then waits
// for the consumer goroutine to see that record, records
// time.Since(stamp), and publishes the next. Measures the full chain
// — producer wire cost + broker append + consumer wire cost — on
// a single record with no pipeline buildup.
//
// Ping-pong is the canonical shape for "how quickly does an event
// reach a listener?" — a tight pipelined producer would instead
// measure queue depth and overstate the number, since each record
// then has to wait for the prior records' Poll batch to drain.
//
// The consumer uses direct Fetch (MaxWaitMs=0, non-blocking) busy-
// polled on its own goroutine, rather than sdk.Consumer.Poll. This
// bypasses the SDK's long-poll pump — otherwise the broker's current
// 25 ms server-side fetchPollInterval would floor every iteration at
// ~25 ms and the measurement would report broker-long-poll-tick, not
// end-to-end latency. Follow-up: make long-poll notification-driven
// on the broker so the SDK Consumer path matches this ceiling.

// TestLatency_EndToEnd_Inproc measures produce→consume latency with
// both sides on the in-process transport. No network RTT; upper bound
// on how fast an event can traverse the broker end to end.
func TestLatency_EndToEnd_Inproc(t *testing.T) {
	for _, size := range payloadSizes {
		t.Run(fmt.Sprintf("%dB", size), func(t *testing.T) {
			broker := embed.NewMemory()
			t.Cleanup(func() { _ = broker.Close() })
			if err := broker.CreateTopic(embed.TopicSpec{Name: "lat", PartitionCount: 1}); err != nil {
				t.Fatalf("CreateTopic: %v", err)
			}
			tr := broker.Transport()
			runEndToEnd(t, tr, tr, size, "EndToEnd/Inproc")
		})
	}
}

// TestLatency_EndToEnd_Network is the realistic deployment shape:
// producer and consumer each on their own TCP connection to the broker.
func TestLatency_EndToEnd_Network(t *testing.T) {
	for _, size := range payloadSizes {
		t.Run(fmt.Sprintf("%dB", size), func(t *testing.T) {
			broker := embed.NewMemory()
			t.Cleanup(func() { _ = broker.Close() })
			addr, err := broker.Listen("127.0.0.1:0")
			if err != nil {
				t.Fatalf("Listen: %v", err)
			}
			prodTr, err := holocronnet.Dial(addr)
			if err != nil {
				t.Fatalf("Dial prod: %v", err)
			}
			t.Cleanup(func() { _ = prodTr.Close() })
			if err := prodTr.CreateTopic(context.Background(), sdk.TopicSpec{Name: "lat", PartitionCount: 1}); err != nil {
				t.Fatalf("CreateTopic: %v", err)
			}
			readTr, err := holocronnet.Dial(addr)
			if err != nil {
				t.Fatalf("Dial read: %v", err)
			}
			t.Cleanup(func() { _ = readTr.Close() })
			runEndToEnd(t, prodTr, readTr, size, "EndToEnd/Network")
		})
	}
}

// TestLatency_EndToEnd_Consumer_Network is the full-SDK path: the
// consumer side uses sdk.Consumer.Poll (long-poll Fetch under the
// hood) rather than direct Transport.Fetch busy-polling. Before the
// broker's notification-driven long-poll landed, this was ~27 ms per
// iteration (25 ms server-side fetchPollInterval). Now it should
// track the direct-Fetch Network row above.
func TestLatency_EndToEnd_Consumer_Network(t *testing.T) {
	for _, size := range payloadSizes {
		t.Run(fmt.Sprintf("%dB", size), func(t *testing.T) {
			broker := embed.NewMemory()
			t.Cleanup(func() { _ = broker.Close() })
			addr, err := broker.Listen("127.0.0.1:0")
			if err != nil {
				t.Fatalf("Listen: %v", err)
			}
			prodTr, err := holocronnet.Dial(addr)
			if err != nil {
				t.Fatalf("Dial prod: %v", err)
			}
			t.Cleanup(func() { _ = prodTr.Close() })
			if err := prodTr.CreateTopic(context.Background(), sdk.TopicSpec{Name: "lat", PartitionCount: 1}); err != nil {
				t.Fatalf("CreateTopic: %v", err)
			}
			readTr, err := holocronnet.Dial(addr)
			if err != nil {
				t.Fatalf("Dial read: %v", err)
			}
			t.Cleanup(func() { _ = readTr.Close() })
			runEndToEndConsumer(t, prodTr, readTr, size, "EndToEnd/Consumer/Network")
		})
	}
}

// runEndToEnd drives the ping-pong harness. A goroutine busy-polls
// readTr.Fetch(maxWaitMs=0) and forwards each record onto recCh. The
// test goroutine publishes one stamped record, waits for its arrival
// on recCh, records latency, then publishes the next. First
// e2eWarmupSamples latencies are dropped.
func runEndToEnd(t *testing.T, prodTr, readTr sdk.Transport, size int, label string) {
	t.Helper()
	ctx := context.Background()
	part := proto.PartitionRef{Topic: "lat", Index: 0}

	// Record channel buffered to one — producer blocks until the
	// consumer has drained the previous record before publishing the
	// next one.
	recCh := make(chan proto.Record, 1)
	consumerCtx, stopConsumer := context.WithCancel(ctx)
	defer stopConsumer()

	go func() {
		var cursor int64
		for {
			if consumerCtx.Err() != nil {
				return
			}
			recs, ferr := readTr.Fetch(consumerCtx, part, cursor, 1)
			if ferr != nil {
				if consumerCtx.Err() == nil {
					t.Errorf("Fetch: %v", ferr)
				}
				return
			}
			for _, rec := range recs {
				select {
				case recCh <- rec:
					cursor = rec.Offset + 1
				case <-consumerCtx.Done():
					return
				}
			}
		}
	}()

	total := e2eWarmupSamples + e2eMeasureSamples
	latencies := make([]time.Duration, 0, total)
	payload := make([]byte, size)
	for i := 0; i < total; i++ {
		binary.BigEndian.PutUint64(payload[:8], uint64(time.Now().UnixNano()))
		if _, err := prodTr.Publish(ctx, part, proto.Record{Value: payload}); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
		select {
		case rec := <-recCh:
			stampNs := int64(binary.BigEndian.Uint64(rec.Value[:8]))
			latencies = append(latencies, time.Since(time.Unix(0, stampNs)))
		case <-time.After(5 * time.Second):
			t.Fatalf("consumer stalled waiting for record %d", i)
		}
	}

	h := &latencyHistogram{samples: latencies[e2eWarmupSamples:]}
	t.Logf("%s/%dB  %s", label, size, h.report())
}

// runEndToEndConsumer is runEndToEnd but with the consumer side
// driven by sdk.Consumer.Poll instead of direct Transport.Fetch.
// Exercises the long-poll wake-up path end to end — the number is
// the one a realistic SDK consumer actually observes.
func runEndToEndConsumer(t *testing.T, prodTr, readTr sdk.Transport, size int, label string) {
	t.Helper()
	ctx := context.Background()
	part := proto.PartitionRef{Topic: "lat", Index: 0}

	consumer, err := sdk.NewConsumer(readTr)
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	t.Cleanup(func() { _ = consumer.Close() })
	if err := consumer.Assign(ctx, part, 0); err != nil {
		t.Fatalf("Assign: %v", err)
	}

	recCh := make(chan proto.Record, 1)
	consumerCtx, stopConsumer := context.WithCancel(ctx)
	defer stopConsumer()
	go func() {
		for {
			recs, perr := consumer.Poll(consumerCtx, 1)
			if perr != nil {
				if consumerCtx.Err() == nil {
					t.Errorf("Poll: %v", perr)
				}
				return
			}
			for _, rec := range recs {
				select {
				case recCh <- rec:
				case <-consumerCtx.Done():
					return
				}
			}
		}
	}()

	total := e2eWarmupSamples + e2eMeasureSamples
	latencies := make([]time.Duration, 0, total)
	payload := make([]byte, size)
	for i := 0; i < total; i++ {
		binary.BigEndian.PutUint64(payload[:8], uint64(time.Now().UnixNano()))
		if _, err := prodTr.Publish(ctx, part, proto.Record{Value: payload}); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
		select {
		case rec := <-recCh:
			stampNs := int64(binary.BigEndian.Uint64(rec.Value[:8]))
			latencies = append(latencies, time.Since(time.Unix(0, stampNs)))
		case <-time.After(5 * time.Second):
			t.Fatalf("consumer stalled waiting for record %d", i)
		}
	}

	h := &latencyHistogram{samples: latencies[e2eWarmupSamples:]}
	t.Logf("%s/%dB  %s", label, size, h.report())
}
