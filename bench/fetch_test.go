package bench_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// Fetch benchmarks measure consumer-side cost. Since Fetch reads
// records at a cursor, every iteration needs a record available on
// the topic. Rather than pre-producing a bounded set (which can be
// exhausted by a tight b.N loop), each scenario spawns a background
// producer goroutine that keeps the topic well ahead of the reader.
// Measurement scope is the reader; the producer is throttled-via-
// natural-pacing to stay just-above where the reader is.

// seedBatchSize bounds records per PublishBatch call. 100 amortizes
// the RPC round trip (~1 MB wire frame at 10 KiB records — still well
// under the broker's max-frame limit) and matches
// BenchmarkFetchBatch_Network's batching granularity.
const seedBatchSize = 100

// seedProducer runs a goroutine that publishes payload-sized records
// into (topic, 0) on the given transport via PublishBatch. Returns a
// stop function. Used by every Fetch/Consumer bench so the reader
// never starves.
//
// Previously used single-record Publish, which capped producer
// throughput at ~35k records/sec. For Consumer benches whose Poll
// can run at 200k+/sec, that cap meant the "per-iteration" time
// measured producer publish latency rather than consumer Poll cost
// (profile showed 80% of BenchmarkConsumerPoll_Assign_Network.func1
// in seedProducer, only 8% in Consumer.Poll). PublishBatch lifts
// the producer ceiling ~50-100×, letting the bench actually measure
// what it claims to.
//
// When cursor is non-nil, the producer paces itself to stay at most
// maxAhead records ahead of cursor.Load(), bounding in-memory
// accumulation at approximately payloadSize × maxAhead bytes. The
// MemoryStore has no retention, so without this cap a producer
// outrunning its consumer OOMs the process at large payload sizes.
// Callers pass nil only when they genuinely want unbounded
// buffering, which is rarely what you want.
func seedProducer(ctx context.Context, tr sdk.Transport, topic string, payloadSize int, initial int, cursor *atomic.Int64, maxAhead int) func() {
	part := proto.PartitionRef{Topic: topic, Index: 0}
	payload := make([]byte, payloadSize)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	// Records share the payload slice — fine because the broker and
	// SDK treat record Value as read-only. The records slice itself
	// is reused across batch calls (PublishBatch does not retain it).
	batch := make([]proto.Record, seedBatchSize)
	for i := range batch {
		batch[i] = proto.Record{Value: payload}
	}

	// Pre-seed enough records for first Poll to never return empty.
	// Overshoots by at most seedBatchSize - 1 records, which is fine.
	var produced int64
	for produced < int64(initial) {
		_, _ = tr.PublishBatch(ctx, part, batch)
		produced += int64(seedBatchSize)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if cursor != nil && produced-cursor.Load() > int64(maxAhead) {
				// Reader is far enough behind that buffering more
				// records would grow MemoryStore without bound.
				// Sleep briefly to let the reader catch up.
				select {
				case <-stop:
					return
				case <-time.After(100 * time.Microsecond):
				}
				continue
			}
			_, _ = tr.PublishBatch(ctx, part, batch)
			produced += int64(seedBatchSize)
		}
	}()
	return func() { close(stop); wg.Wait() }
}

// BenchmarkFetch_Inproc — single-record Fetch from an inproc broker.
// Upper bound on broker read cost: no network, no decoding.
func BenchmarkFetch_Inproc(b *testing.B) {
	for _, size := range payloadSizes {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			broker := embed.NewMemory()
			b.Cleanup(func() { _ = broker.Close() })
			if err := broker.CreateTopic(embed.TopicSpec{Name: "bench", PartitionCount: 1}); err != nil {
				b.Fatalf("CreateTopic: %v", err)
			}
			tr := broker.Transport()
			ctx := context.Background()
			var cursor atomic.Int64
			stop := seedProducer(ctx, tr, "bench", size, 1024, &cursor, 4096)
			b.Cleanup(stop)
			part := proto.PartitionRef{Topic: "bench", Index: 0}

			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				recs, err := tr.Fetch(ctx, part, cursor.Load(), 1)
				if err != nil {
					b.Fatalf("Fetch: %v", err)
				}
				if len(recs) == 0 {
					// Producer hasn't caught up; retry at same cursor.
					i--
					continue
				}
				cursor.Store(recs[0].Offset + 1)
			}
		})
	}
}

// BenchmarkFetch_Network — single-record Fetch over TCP. Dominated
// by RTT at small sizes.
func BenchmarkFetch_Network(b *testing.B) {
	for _, size := range payloadSizes {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			broker := embed.NewMemory()
			b.Cleanup(func() { _ = broker.Close() })
			addr, err := broker.Listen("127.0.0.1:0")
			if err != nil {
				b.Fatalf("Listen: %v", err)
			}
			seedTr, err := holocronnet.Dial(addr)
			if err != nil {
				b.Fatalf("Dial seed: %v", err)
			}
			b.Cleanup(func() { _ = seedTr.Close() })
			ctx := context.Background()
			if err := seedTr.CreateTopic(ctx, sdk.TopicSpec{Name: "bench", PartitionCount: 1}); err != nil {
				b.Fatalf("CreateTopic: %v", err)
			}
			var cursor atomic.Int64
			stop := seedProducer(ctx, seedTr, "bench", size, 1024, &cursor, 4096)
			b.Cleanup(stop)

			// Reader on its own connection so its RTT isn't shared
			// with the producer.
			readTr, err := holocronnet.Dial(addr)
			if err != nil {
				b.Fatalf("Dial read: %v", err)
			}
			b.Cleanup(func() { _ = readTr.Close() })
			part := proto.PartitionRef{Topic: "bench", Index: 0}

			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				recs, err := readTr.Fetch(ctx, part, cursor.Load(), 1)
				if err != nil {
					b.Fatalf("Fetch: %v", err)
				}
				if len(recs) == 0 {
					i--
					continue
				}
				cursor.Store(recs[0].Offset + 1)
			}
		})
	}
}

// BenchmarkFetchBatch_Network — Fetch with maxRecords=100 per call.
// Measures the throughput ceiling for a single reader on a single
// connection. One iteration = one batched Fetch round trip.
func BenchmarkFetchBatch_Network(b *testing.B) {
	const batchSize = 100
	for _, size := range payloadSizes {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			broker := embed.NewMemory()
			b.Cleanup(func() { _ = broker.Close() })
			addr, err := broker.Listen("127.0.0.1:0")
			if err != nil {
				b.Fatalf("Listen: %v", err)
			}
			seedTr, err := holocronnet.Dial(addr)
			if err != nil {
				b.Fatalf("Dial seed: %v", err)
			}
			b.Cleanup(func() { _ = seedTr.Close() })
			ctx := context.Background()
			if err := seedTr.CreateTopic(ctx, sdk.TopicSpec{Name: "bench", PartitionCount: 1}); err != nil {
				b.Fatalf("CreateTopic: %v", err)
			}
			// Keep the reader well ahead — initial seed is at least
			// b.N * batchSize to avoid the retry path dominating.
			var cursor atomic.Int64
			stop := seedProducer(ctx, seedTr, "bench", size, 8*batchSize, &cursor, 4096)
			b.Cleanup(stop)

			readTr, err := holocronnet.Dial(addr)
			if err != nil {
				b.Fatalf("Dial read: %v", err)
			}
			b.Cleanup(func() { _ = readTr.Close() })
			part := proto.PartitionRef{Topic: "bench", Index: 0}

			b.ReportAllocs()
			b.SetBytes(int64(size) * int64(batchSize))
			b.ResetTimer()

			var remaining = int64(b.N)
			for atomic.LoadInt64(&remaining) > 0 {
				recs, err := readTr.Fetch(ctx, part, cursor.Load(), batchSize)
				if err != nil {
					b.Fatalf("Fetch: %v", err)
				}
				if len(recs) == 0 {
					time.Sleep(100 * time.Microsecond)
					continue
				}
				cursor.Store(recs[len(recs)-1].Offset + 1)
				atomic.AddInt64(&remaining, -1)
			}
		})
	}
}
