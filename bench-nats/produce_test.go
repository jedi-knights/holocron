package nats_bench_test

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// payloadSizes mirrors ./bench/produce_test.go so a side-by-side
// read of the two outputs is honest.
var payloadSizes = []int{100, 1_024, 10_240, 102_400}

// natsURL returns the broker address. Default matches the docker
// run line in the package doc; override via NATS_URL.
func natsURL() string {
	if v := os.Getenv("NATS_URL"); v != "" {
		return v
	}
	return nats.DefaultURL
}

// natsReplicas returns the stream replication factor. Default 1
// matches the single-container start script; the cross-system R=3
// orchestration sets NATS_BENCH_REPLICAS=3 to exercise the
// quorum-replicated path against the 3-node docker-compose profile.
// Invalid values fail loudly rather than silently defaulting.
func natsReplicas(tb testing.TB) int {
	tb.Helper()
	v := os.Getenv("NATS_BENCH_REPLICAS")
	if v == "" {
		return 1
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		tb.Fatalf("NATS_BENCH_REPLICAS=%q: must be a positive integer", v)
	}
	return n
}

// connectJS wires up a JetStream context against a stream named
// bench with a single subject. If the stream exists already (prior
// run), it's reused.
func connectJS(tb testing.TB) (jetstream.JetStream, func()) {
	tb.Helper()
	nc, err := nats.Connect(natsURL(), nats.MaxReconnects(0))
	if err != nil {
		tb.Skipf("no NATS broker at %s (skipping; start one with `docker run -d --rm --name bench-nats -p 4222:4222 nats:2.10 -js`): %v", natsURL(), err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		tb.Fatalf("jetstream.New: %v", err)
	}
	ctx := context.Background()
	stream, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      "bench",
		Subjects:  []string{"bench.events"},
		Retention: jetstream.LimitsPolicy,
		Storage:   jetstream.FileStorage,
		Replicas:  natsReplicas(tb),
	})
	if err != nil {
		nc.Close()
		tb.Fatalf("CreateOrUpdateStream: %v", err)
	}
	// Purge between runs so each bench starts with an empty stream.
	// Non-fatal — brand-new stream purges to zero harmlessly.
	_ = stream.Purge(ctx)
	return js, func() { nc.Close() }
}

// BenchmarkProduce_Network_NATS is the direct peer of
// BenchmarkProduce_Network in ./bench. Same record sizes, same
// shape: one TCP connection, synchronous Publish per record, ack
// before the next call.
func BenchmarkProduce_Network_NATS(b *testing.B) {
	for _, size := range payloadSizes {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			js, cleanup := connectJS(b)
			b.Cleanup(cleanup)
			ctx := context.Background()
			payload := make([]byte, size)
			for i := range payload {
				payload[i] = byte(i % 251)
			}

			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				if _, err := js.Publish(ctx, "bench.events", payload); err != nil {
					b.Fatalf("Publish: %v", err)
				}
			}
		})
	}
}

// BenchmarkProduceAsync_Network_NATS is the closest JetStream analog
// to Holocron's PublishBatch: PublishAsync returns immediately and
// the client aggregates acks in the background. Measures pipeline
// throughput rather than per-call latency. Flush at the end so the
// benchmark doesn't under-count unacked publishes.
func BenchmarkProduceAsync_Network_NATS(b *testing.B) {
	for _, size := range payloadSizes {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			js, cleanup := connectJS(b)
			b.Cleanup(cleanup)
			ctx := context.Background()
			payload := make([]byte, size)
			for i := range payload {
				payload[i] = byte(i % 251)
			}

			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				if _, err := js.PublishAsync("bench.events", payload); err != nil {
					b.Fatalf("PublishAsync: %v", err)
				}
			}
			// Drain acks so we don't return before the broker has
			// durably recorded every publish.
			select {
			case <-js.PublishAsyncComplete():
			case <-ctx.Done():
				b.Fatalf("ack drain: %v", ctx.Err())
			}
		})
	}
}
