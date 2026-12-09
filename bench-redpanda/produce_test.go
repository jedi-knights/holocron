package redpanda_bench_test

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// payloadSizes mirrors the Holocron and NATS benches so the numbers
// line up for a 3-way read.
var payloadSizes = []int{100, 1_024, 10_240, 102_400}

// brokers returns the address list. Default matches the docker run
// line in the start script; override via REDPANDA_BROKERS.
func brokers() []string {
	if v := os.Getenv("REDPANDA_BROKERS"); v != "" {
		return strings.Split(v, ",")
	}
	return []string{"127.0.0.1:9092"}
}

// redpandaReplicationFactor returns the topic replication factor.
// Default 1 matches the single-container start script; the
// cross-system R=3 orchestration sets REDPANDA_BENCH_REPLICATION_FACTOR=3
// against the 3-node docker-compose profile. Invalid values fail
// loudly rather than silently defaulting.
func redpandaReplicationFactor(tb testing.TB) int16 {
	tb.Helper()
	v := os.Getenv("REDPANDA_BENCH_REPLICATION_FACTOR")
	if v == "" {
		return 1
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > 32767 {
		tb.Fatalf("REDPANDA_BENCH_REPLICATION_FACTOR=%q: must be a positive int16", v)
	}
	return int16(n)
}

// connectClient builds a Kafka client producing to a single-partition
// topic named "bench". acks=all matches Holocron's durable-publish
// semantic; manual flushing isolates per-call latency from lingering.
func connectClient(tb testing.TB) *kgo.Client {
	tb.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers()...),
		kgo.DefaultProduceTopic("bench"),
		// acks=all — the broker durably commits before the ack
		// lands, matching Holocron's Publish contract.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Linger=0 keeps sync measurements honest. BatchMaxBytes is
		// generous enough that the 100 KiB record fits in a single
		// batch instead of fragmenting.
		kgo.ProducerLinger(0),
		kgo.ProducerBatchMaxBytes(16<<20),
	)
	if err != nil {
		tb.Skipf("no Redpanda broker at %s (skipping; start one with scripts/start-redpanda.sh): %v", brokers(), err)
	}
	// Create the topic with 1 partition so the first produce doesn't
	// race the broker's metadata resolution. Idempotent: "already
	// exists" is fine, anything else aborts.
	req := kmsg.NewPtrCreateTopicsRequest()
	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic = "bench"
	topic.NumPartitions = 1
	topic.ReplicationFactor = redpandaReplicationFactor(tb)
	req.Topics = append(req.Topics, topic)
	resp, err := req.RequestWith(context.Background(), cl)
	if err != nil {
		cl.Close()
		tb.Fatalf("CreateTopicsRequest: %v", err)
	}
	for _, t := range resp.Topics {
		if t.ErrorCode == 0 {
			continue
		}
		e := kerr.ErrorForCode(t.ErrorCode)
		if e == kerr.TopicAlreadyExists {
			continue
		}
		cl.Close()
		tb.Fatalf("CreateTopics %s: %v", t.Topic, e)
	}
	return cl
}

// connectClientBatched mirrors connectClient but with a 5 ms linger
// so franz-go coalesces records into real Kafka produce batches.
// Used by the async pipelined scenario.
func connectClientBatched(b *testing.B) *kgo.Client {
	b.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers()...),
		kgo.DefaultProduceTopic("bench"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(5*time.Millisecond),
		kgo.ProducerBatchMaxBytes(16<<20),
	)
	if err != nil {
		b.Skipf("no Redpanda broker at %s: %v", brokers(), err)
	}
	req := kmsg.NewPtrCreateTopicsRequest()
	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic = "bench"
	topic.NumPartitions = 1
	topic.ReplicationFactor = redpandaReplicationFactor(b)
	req.Topics = append(req.Topics, topic)
	resp, err := req.RequestWith(context.Background(), cl)
	if err != nil {
		cl.Close()
		b.Fatalf("CreateTopicsRequest: %v", err)
	}
	for _, t := range resp.Topics {
		if t.ErrorCode == 0 {
			continue
		}
		e := kerr.ErrorForCode(t.ErrorCode)
		if e == kerr.TopicAlreadyExists {
			continue
		}
		cl.Close()
		b.Fatalf("CreateTopics %s: %v", t.Topic, e)
	}
	return cl
}

// BenchmarkProduce_Network_Redpanda is the direct peer of
// BenchmarkProduce_Network (Holocron) and BenchmarkProduce_Network_NATS.
// Synchronous: each Publish waits for broker ack before the next.
func BenchmarkProduce_Network_Redpanda(b *testing.B) {
	for _, size := range payloadSizes {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			cl := connectClient(b)
			b.Cleanup(cl.Close)
			ctx := context.Background()
			payload := make([]byte, size)
			for i := range payload {
				payload[i] = byte(i % 251)
			}

			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				rec := &kgo.Record{Topic: "bench", Value: payload}
				// ProduceSync is the per-call-ack primitive — direct
				// peer of Holocron's Publish and NATS's js.Publish.
				results := cl.ProduceSync(ctx, rec)
				if err := results.FirstErr(); err != nil {
					b.Fatalf("ProduceSync: %v", err)
				}
			}
		})
	}
}

// BenchmarkProduceAsync_Network_Redpanda measures pipeline throughput
// via franz-go's async Produce. Direct peer of
// BenchmarkProduceAsync_Network_NATS and Holocron's
// BenchmarkProduceBatch_Network — unit is one async-call per
// iteration; we wait on a WaitGroup at the end so measurement
// covers durably-committed records only.
//
// This path uses a client with a short ProducerLinger so franz-go
// aggregates records into Kafka ProduceRequest batches — the
// equivalent of Holocron's PublishBatch and NATS's PublishAsync
// coalescing. Without linger the "async" path degrades into one
// RPC per record and the number stops being comparable.
func BenchmarkProduceAsync_Network_Redpanda(b *testing.B) {
	for _, size := range payloadSizes {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			cl := connectClientBatched(b)
			b.Cleanup(cl.Close)
			ctx := context.Background()
			payload := make([]byte, size)
			for i := range payload {
				payload[i] = byte(i % 251)
			}

			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()

			var wg sync.WaitGroup
			var fatalOnce sync.Once
			var fatalErr atomic.Pointer[error]
			wg.Add(b.N)
			for i := 0; i < b.N; i++ {
				cl.Produce(ctx, &kgo.Record{Topic: "bench", Value: payload}, func(_ *kgo.Record, err error) {
					defer wg.Done()
					if err != nil {
						fatalOnce.Do(func() { fatalErr.Store(&err) })
					}
				})
			}
			wg.Wait()
			if p := fatalErr.Load(); p != nil {
				b.Fatalf("Produce: %v", *p)
			}
		})
	}
}
