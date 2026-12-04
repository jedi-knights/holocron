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

// Consumer-level benchmarks measure the SDK consumer path, not the
// raw Fetch RPC. Includes the pump goroutine, position tracking, and
// — in group mode — background heartbeats.

// BenchmarkConsumerPoll_Assign_Network measures the steady-state
// throughput of a self-managed (no group) SDK Consumer. One
// iteration = one record delivered via Poll.
func BenchmarkConsumerPoll_Assign_Network(b *testing.B) {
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
			stop := seedProducer(ctx, seedTr, "bench", size, 4096)
			b.Cleanup(stop)

			readTr, err := holocronnet.Dial(addr)
			if err != nil {
				b.Fatalf("Dial read: %v", err)
			}
			b.Cleanup(func() { _ = readTr.Close() })

			consumer, err := sdk.NewConsumer(readTr)
			if err != nil {
				b.Fatalf("NewConsumer: %v", err)
			}
			b.Cleanup(func() { _ = consumer.Close() })
			if err := consumer.Assign(ctx, proto.PartitionRef{Topic: "bench", Index: 0}, 0); err != nil {
				b.Fatalf("Assign: %v", err)
			}

			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				for {
					pollCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
					recs, err := consumer.Poll(pollCtx, 1)
					cancel()
					if err != nil && ctx.Err() == nil {
						b.Fatalf("Poll: %v", err)
					}
					if len(recs) > 0 {
						break
					}
				}
			}
		})
	}
}

// BenchmarkConsumerPoll_Group_Network measures the same shape in
// group-coordinated mode. Compare against Assign to see the per-poll
// cost of running an active heartbeat alongside.
func BenchmarkConsumerPoll_Group_Network(b *testing.B) {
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
			stop := seedProducer(ctx, seedTr, "bench", size, 4096)
			b.Cleanup(stop)

			readTr, err := holocronnet.Dial(addr)
			if err != nil {
				b.Fatalf("Dial read: %v", err)
			}
			b.Cleanup(func() { _ = readTr.Close() })

			consumer, err := sdk.NewConsumer(readTr, sdk.WithGroup("bench-group"))
			if err != nil {
				b.Fatalf("NewConsumer: %v", err)
			}
			b.Cleanup(func() { _ = consumer.Close() })
			if err := consumer.Subscribe(ctx, "bench", 0); err != nil {
				b.Fatalf("Subscribe: %v", err)
			}

			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				for {
					pollCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
					recs, err := consumer.Poll(pollCtx, 1)
					cancel()
					if err != nil && ctx.Err() == nil {
						b.Fatalf("Poll: %v", err)
					}
					if len(recs) > 0 {
						break
					}
				}
			}
		})
	}
}

// BenchmarkConsumerGroup_JoinLatency_Network measures one-time group
// startup cost: from fresh Consumer to first record delivered via
// Poll. Each iteration is independent — new consumer, fresh
// JoinGroup, read one record, close. Emits are per-second because
// each iteration is long (> 1 ms).
func BenchmarkConsumerGroup_JoinLatency_Network(b *testing.B) {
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
	// One large seed so every iteration has a record waiting.
	stop := seedProducer(ctx, seedTr, "bench", 100, 1024)
	b.Cleanup(stop)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		readTr, err := holocronnet.Dial(addr)
		if err != nil {
			b.Fatalf("Dial read: %v", err)
		}
		// Unique group per iteration so each measures a cold join,
		// not a re-join into an established group. Member-ID
		// allocation + initial rebalance round-trip is the cost of
		// interest.
		consumer, err := sdk.NewConsumer(readTr, sdk.WithGroup(fmt.Sprintf("bench-group-%d", i)))
		if err != nil {
			b.Fatalf("NewConsumer: %v", err)
		}
		if err := consumer.Subscribe(ctx, "bench", 0); err != nil {
			b.Fatalf("Subscribe: %v", err)
		}
		for {
			pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			recs, err := consumer.Poll(pollCtx, 1)
			cancel()
			if err != nil && ctx.Err() == nil {
				b.Fatalf("Poll: %v", err)
			}
			if len(recs) > 0 {
				break
			}
		}
		_ = consumer.Close()
		_ = readTr.Close()
	}
}
