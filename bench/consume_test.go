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
			var cursor atomic.Int64
			stop := seedProducer(ctx, seedTr, "bench", size, 4096, &cursor, 4096)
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
						cursor.Store(recs[len(recs)-1].Offset + 1)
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
			var cursor atomic.Int64
			stop := seedProducer(ctx, seedTr, "bench", size, 4096, &cursor, 4096)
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
						cursor.Store(recs[len(recs)-1].Offset + 1)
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
	// One large seed so every iteration has a record waiting. The
	// bench only polls 1 record per iteration; at 100 B payload even
	// unbounded production over the bench walltime buffers only a
	// few MB, so no cursor-based backpressure is needed.
	stop := seedProducer(ctx, seedTr, "bench", 100, 1024, nil, 0)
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

// seedProducerSpread is seedProducer for a multi-partition topic:
// pre-seeds `initial` records across every partition and keeps one
// background goroutine per partition filling that partition
// continuously. The per-partition goroutines run in parallel so the
// seed rate scales with partition count — otherwise a single-threaded
// seeder would cap the consumer bench at one-partition's Publish
// latency and mask the fan-in parallelism we want to observe.
func seedProducerSpread(ctx context.Context, tr sdk.Transport, topic string, numParts int32, payloadSize int, initial int) func() {
	payload := make([]byte, payloadSize)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	// Pre-seed `initial` records spread evenly across partitions so
	// the Consumer's first Polls never wait on an empty partition.
	for i := 0; i < initial; i++ {
		part := proto.PartitionRef{Topic: topic, Index: int32(i) % numParts}
		_, _ = tr.Publish(ctx, part, proto.Record{Value: payload})
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for pi := int32(0); pi < numParts; pi++ {
		part := proto.PartitionRef{Topic: topic, Index: pi}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = tr.Publish(ctx, part, proto.Record{Value: payload})
				}
			}
		}()
	}
	return func() { close(stop); wg.Wait() }
}

// BenchmarkConsumerPollMultiPartition_Network sweeps partition count
// on the Consumer side to show the architectural symmetry with the
// producer-side multi-partition bench (PR #73). Each partition
// subscription spawns its own pump goroutine on the SDK side; those
// pumps all share one TCP connection via rpcConn (PR #74) and
// pipelined conn.call (PR #70) demultiplexes concurrent long-poll
// Fetches by wire v11 reqID. The broker's serveConn (PR #72) spawns
// a handler goroutine per request so N partitions' Fetches resolve
// in parallel on their per-partition locks.
//
// One iteration = one record delivered via Poll(1). Throughput
// should scale with partition count up to the point where the
// per-partition append lock on the seed producer side or the
// single-connection write mutex becomes the ceiling.
func BenchmarkConsumerPollMultiPartition_Network(b *testing.B) {
	sizes := []int{1024, 10240}
	partitionCounts := []int32{1, 2, 4, 8}
	for _, size := range sizes {
		for _, parts := range partitionCounts {
			b.Run(fmt.Sprintf("%dB/p%d", size, parts), func(b *testing.B) {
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
				if err := seedTr.CreateTopic(ctx, sdk.TopicSpec{Name: "bench", PartitionCount: parts}); err != nil {
					b.Fatalf("CreateTopic: %v", err)
				}
				// Pre-seed 4096 per partition so no pump stalls on
				// an empty partition during measurement.
				stop := seedProducerSpread(ctx, seedTr, "bench", parts, size, 4096*int(parts))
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
				// Assign every partition so each one gets its own pump.
				// Subscribe would pick the partitions up implicitly, but
				// Assign is the Self-Managed shape measured by the
				// single-partition bench above — keep the two directly
				// comparable.
				for pi := int32(0); pi < parts; pi++ {
					if err := consumer.Assign(ctx, proto.PartitionRef{Topic: "bench", Index: pi}, 0); err != nil {
						b.Fatalf("Assign p%d: %v", pi, err)
					}
				}

				b.ReportAllocs()
				b.SetBytes(int64(size))
				b.ResetTimer()

				// Use a buffered Poll(256) cadence so each op
				// corresponds to one record delivered, not one
				// Poll RTT. Without this the benchmark measures
				// Poll-call overhead (~40 µs) instead of the
				// aggregated pump throughput we want to observe
				// scaling.
				var buf []proto.Record
				for i := 0; i < b.N; i++ {
					for len(buf) == 0 {
						pollCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
						recs, err := consumer.Poll(pollCtx, 256)
						cancel()
						if err != nil && ctx.Err() == nil {
							b.Fatalf("Poll: %v", err)
						}
						buf = recs
					}
					buf = buf[1:]
				}
			})
		}
	}
}
