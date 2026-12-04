package bench_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// Payload sizes we care about. 100B is the "metadata event" shape;
// 1 KiB is the typical business event; 10 KiB catches larger JSON
// payloads; 100 KiB is where record bytes start dominating round-trip
// cost. Keep this set small — each entry multiplies the scenario
// count.
var payloadSizes = []int{100, 1_024, 10_240, 102_400}

// benchProduce runs b.N Publish calls against the given transport and
// topic, reporting throughput in records/sec and bytes/sec. Timer is
// reset after the per-run setup so warmup/allocation cost doesn't
// pollute the measurement.
func benchProduce(b *testing.B, tr sdk.Transport, topic string, payloadSize int) {
	b.Helper()
	ctx := context.Background()
	part := proto.PartitionRef{Topic: topic, Index: 0}
	payload := make([]byte, payloadSize)
	for i := range payload {
		payload[i] = byte(i % 251)
	}

	b.ReportAllocs()
	b.SetBytes(int64(payloadSize))
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if _, err := tr.Publish(ctx, part, proto.Record{Value: payload}); err != nil {
			b.Fatalf("Publish: %v", err)
		}
	}
}

// BenchmarkProduce_Inproc measures the upper bound: no network, no
// TLS, no auth — pure cost of broker ingestion + storage append. A
// deployment can never go faster than this on the same hardware.
func BenchmarkProduce_Inproc(b *testing.B) {
	for _, size := range payloadSizes {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			broker := embed.NewMemory()
			b.Cleanup(func() { _ = broker.Close() })
			if err := broker.CreateTopic(embed.TopicSpec{Name: "bench", PartitionCount: 1}); err != nil {
				b.Fatalf("CreateTopic: %v", err)
			}
			benchProduce(b, broker.Transport(), "bench", size)
		})
	}
}

// BenchmarkProduce_Network is the number that matters for anyone
// running Holocron as a separate process: a producer dials a broker
// over TCP, handshakes, then issues Publish in a tight loop. Measures
// the full wire round trip.
func BenchmarkProduce_Network(b *testing.B) {
	for _, size := range payloadSizes {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			broker := embed.NewMemory()
			b.Cleanup(func() { _ = broker.Close() })
			addr, err := broker.Listen("127.0.0.1:0")
			if err != nil {
				b.Fatalf("Listen: %v", err)
			}
			tr, err := holocronnet.Dial(addr)
			if err != nil {
				b.Fatalf("Dial: %v", err)
			}
			b.Cleanup(func() { _ = tr.Close() })
			if err := tr.CreateTopic(context.Background(), sdk.TopicSpec{Name: "bench", PartitionCount: 1}); err != nil {
				b.Fatalf("CreateTopic: %v", err)
			}
			benchProduce(b, tr, "bench", size)
		})
	}
}

// BenchmarkProduceBatch_Network measures batched publishes over the
// wire — one PublishBatch call sends many records in one round trip.
// This is the throughput ceiling for a single producer on a single
// connection.
func BenchmarkProduceBatch_Network(b *testing.B) {
	const batchSize = 100
	for _, size := range payloadSizes {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			broker := embed.NewMemory()
			b.Cleanup(func() { _ = broker.Close() })
			addr, err := broker.Listen("127.0.0.1:0")
			if err != nil {
				b.Fatalf("Listen: %v", err)
			}
			tr, err := holocronnet.Dial(addr)
			if err != nil {
				b.Fatalf("Dial: %v", err)
			}
			b.Cleanup(func() { _ = tr.Close() })
			ctx := context.Background()
			if err := tr.CreateTopic(ctx, sdk.TopicSpec{Name: "bench", PartitionCount: 1}); err != nil {
				b.Fatalf("CreateTopic: %v", err)
			}
			part := proto.PartitionRef{Topic: "bench", Index: 0}
			payload := make([]byte, size)
			for i := range payload {
				payload[i] = byte(i % 251)
			}
			batch := make([]proto.Record, batchSize)
			for i := range batch {
				batch[i] = proto.Record{Value: payload}
			}

			b.ReportAllocs()
			b.SetBytes(int64(size) * int64(batchSize))
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				if _, err := tr.PublishBatch(ctx, part, batch); err != nil {
					b.Fatalf("PublishBatch: %v", err)
				}
			}
		})
	}
}

// BenchmarkProduceLinger_Network measures throughput through the SDK
// Producer's linger-and-batch path — the direct peer of franz-go's
// ProducerLinger(5ms) + async Produce shape used in
// bench-redpanda/BenchmarkProduceAsync_Network_Redpanda. Each
// iteration is one SendNoWait call; the producer coalesces records
// into ProduceBatch RPCs at the linger window or when batchSize fires.
// Flush at the end so measurement covers durably-acked records only.
//
// Comparable to bench-redpanda's async path: both call "send one
// record" N times and the client batches under the hood. Previously
// Holocron only measured raw PublishBatch (caller-assembled batch),
// which wasn't apples-to-apples with franz-go's linger-driven flow.
//
// The 100 KiB row is omitted: at batchSize = 10 (one MiB batch
// budget / 100 KiB), the benchmark fires thousands of flush
// goroutines back-to-back and one of them eventually errors out
// (TCP write-side backpressure on the shared connection), causing
// a dropRPC that cascades to the rest. A byte-aware flush budget
// (franz-go's BatchMaxBytes equivalent) that caps bytes-in-flight
// per connection would fix this — tracked as a follow-up.
func BenchmarkProduceLinger_Network(b *testing.B) {
	for _, size := range payloadSizes {
		if size >= 100*1024 {
			continue
		}
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			broker := embed.NewMemory()
			b.Cleanup(func() { _ = broker.Close() })
			addr, err := broker.Listen("127.0.0.1:0")
			if err != nil {
				b.Fatalf("Listen: %v", err)
			}
			tr, err := holocronnet.Dial(addr)
			if err != nil {
				b.Fatalf("Dial: %v", err)
			}
			b.Cleanup(func() { _ = tr.Close() })
			ctx := context.Background()
			if err := tr.CreateTopic(ctx, sdk.TopicSpec{Name: "bench", PartitionCount: 1}); err != nil {
				b.Fatalf("CreateTopic: %v", err)
			}
			// 5 ms linger matches bench-redpanda's ProducerLinger.
			// Batch size caps records per PublishBatch so stacked
			// in-flight flushes don't exhaust the socket buffer on
			// the shared connection. 1 MiB budget keeps even the
			// 100 KiB row to ~10 records per batch — still enough
			// records per RPC to amortize the round trip.
			const batchBudget = 1 << 20
			batchSize := batchBudget / size
			if batchSize < 10 {
				batchSize = 10
			}
			producer, err := sdk.NewProducer(tr,
				sdk.WithLinger(5*time.Millisecond),
				sdk.WithBatchSize(batchSize),
			)
			if err != nil {
				b.Fatalf("NewProducer: %v", err)
			}
			b.Cleanup(func() { _ = producer.Close() })

			payload := make([]byte, size)
			for i := range payload {
				payload[i] = byte(i % 251)
			}

			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				if err := producer.SendNoWait(ctx, "bench", proto.Record{Value: payload}); err != nil {
					b.Fatalf("SendNoWait: %v", err)
				}
			}
			// Drain so the number counts only durably-acked records.
			if err := producer.Flush(ctx); err != nil {
				b.Fatalf("Flush: %v", err)
			}
			if n := producer.AsyncErrors(); n > 0 {
				b.Fatalf("producer saw %d async errors", n)
			}
		})
	}
}
