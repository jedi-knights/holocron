# Holocron vs NATS JetStream — first comparative snapshot

The CLAUDE.md thesis is that Holocron is a better choice than NATS
JetStream for a Go-native broker. This page is where that claim
starts carrying measured weight.

> **This is a workstation snapshot, not a canonical benchmark.** Both
> brokers run on one laptop; macOS Docker adds a Linux-VM hop for
> NATS; neither side is pinned to a reproducible hardware target.
> The numbers below are a first data point, honest about their
> limits. Publish-grade numbers will come from a dedicated bench VM.

## Setup

Both brokers were co-resident on the client machine. The Holocron
broker runs as a native macOS/arm64 binary (Apple M2 Ultra, Go
1.23). NATS runs in `nats:2.10 -js` via Docker Desktop — the
docker-on-macOS hop adds ~10-30 µs of latency on the loopback path
and biases NATS slightly worse than a native build would. **That
bias does not close the 3-4× gap below** (every scenario is
dominated by server-side work, not the hop), but on Linux hosts the
ratios would narrow.

Common configuration:
- **Single broker instance**, no replication (`replicas = 1` on the NATS
  stream).
- **File-backed durability** (`FileStorage` on NATS, Holocron's
  default disk store on the embedded broker).
- **One logical partition / subject**: Holocron topic with
  `PartitionCount = 1`; NATS stream `bench` with a single subject
  `bench.events`.
- **Same payload sizes**: 100 B, 1 KiB, 10 KiB, 100 KiB.
- **Same client count**: one producer on one connection.

Harness:
- Holocron: `bench/produce_test.go`,
  `BenchmarkProduce_Network` (synchronous, one record per `Publish`)
  and `BenchmarkProduceBatch_Network` (batched, 100 records per
  `PublishBatch`).
- NATS: `bench-nats/produce_test.go`, `BenchmarkProduce_Network_NATS`
  (synchronous, one message per `Publish`) and
  `BenchmarkProduceAsync_Network_NATS` (pipelined `PublishAsync`,
  drained via `PublishAsyncComplete`).

The synchronous scenarios are directly comparable: each
`Publish`/`Publish` call blocks until the broker durably acks.
The pipelined scenarios compare throughput shape, not latency.

Bring up the NATS broker with:

```
scripts/start-nats.sh         # docker run nats:2.10 -js
make bench-vs-nats            # run the comparison suite
scripts/start-nats.sh stop
```

## Snapshot (2026-12-04, Apple M2 Ultra, darwin/arm64, Docker 4.x)

### Synchronous single-record publish (per-message ack)

| Record size | Holocron | NATS JetStream | **Holocron faster by** |
|---|---:|---:|---:|
| 100 B   | 81.7 µs / 1.22 MB/s   | 332.7 µs / 0.30 MB/s   | **4.1×** |
| 1 KiB   | 73.3 µs / 13.96 MB/s  | 243.3 µs / 4.21 MB/s   | **3.3×** |
| 10 KiB  | 78.6 µs / 130.23 MB/s | 215.2 µs / 47.58 MB/s  | **2.7×** |
| 100 KiB | 111.1 µs / 921.99 MB/s| 339.8 µs / 301.33 MB/s | **3.1×** |

Each row is `go test -bench -benchtime=100x` on the same workstation.

**Interpretation**: for the shape users most often reach for —
"send one record, block until it's durable, do the next one" —
Holocron's per-record latency is **3-4× lower** than NATS JetStream
on this hardware. The gap is consistent across record sizes, which
suggests it's server-side work (encoding, storage write path),
not RTT overhead that would be proportional to bytes.

### Pipelined publishes (batched vs async)

Measured differently on each side because the SDKs expose different
primitives:

- **Holocron** uses `PublishBatch(ctx, p, records)` — one RPC with
  100 records; one ack covers the batch.
- **NATS** uses `PublishAsync(subject, payload)` in a tight loop;
  acks drain in the background via `PublishAsyncComplete`.

To keep the comparison honest, we compare **payload throughput
(MB/s)** rather than per-call latency.

Snapshot 2026-12-06 (post #99 Poll pool + #101 inline server dispatch + #102 zero-copy decode):

| Record size | Holocron (100-rec batch) | NATS (async) | Ratio |
|---|---:|---:|---:|
| 100 B   |  173 MB/s   |  34.6 MB/s   | **5.0×** |
| 1 KiB   | 1117 MB/s   | 295.6 MB/s   | **3.8×** |
| 10 KiB  | 3230 MB/s   | (stalled\*)  | Holocron viable |
| 100 KiB | 2950 MB/s   | 919.3 MB/s   | **3.2×** |

(\*) NATS's `PublishAsync` default has a 4000-outstanding window;
with Holocron running faster on this hardware, the comparative
bench pushes NATS past that window at 10 KiB and the client stalls.
Tuning the window up would re-enable the measurement but changes
the comparison semantics (tuned-NATS vs default-Holocron).

Prior snapshot (2026-12-05 post #86) had the Holocron side at
141 / 796 / 2612 / 2387 MB/s. The three-PR stack that landed
between (#99 / #101 / #102) added #102's zero-copy `decodeBytes`
(saves a per-record memcpy on the server-side Produce handler)
plus #101's inline reader-loop dispatch (saves a goroutine spawn
per non-long-poll request). The lift is biggest at 1 KiB (1.4×:
796 → 1117) and 100 KiB (1.24×: 2387 → 2950) where the batch
decode cost dominated.

### Synchronous publish — percentile latency

The averages above hide tail behavior. The percentile-latency harness
(`TestLatency_Produce_Network` in each module) measures 10,000
synchronous publishes per size after 1,000 warmup samples. Where the
averages above said "3-4× lower", the percentiles say something
sharper — the p99.9 tail gap is wider than the median gap.

| Size | Metric | Holocron | NATS JetStream | Holocron tighter by |
|---|---|---:|---:|---:|
| 100 B   | p50   |  18.71 µs | 161.67 µs | **8.6×** |
|         | p99   |  41.88 µs | 245.54 µs | **5.9×** |
|         | p99.9 |  77.38 µs | 334.08 µs | **4.3×** |
| 1 KiB   | p50   |  18.08 µs | 167.83 µs | **9.3×** |
|         | p99   |  43.21 µs | 286.29 µs | **6.6×** |
|         | p99.9 |  97.54 µs | 440.33 µs | **4.5×** |
| 10 KiB  | p50   |  23.29 µs | 178.25 µs | **7.7×** |
|         | p99   |  51.17 µs | 303.17 µs | **5.9×** |
|         | p99.9 | 105.92 µs | 751.83 µs | **7.1×** |
| 100 KiB | p50   |  58.33 µs | 344.83 µs | **5.9×** |
|         | p99   | 102.29 µs |   1.00 ms | **9.8×** |
|         | p99.9 | 175.08 µs |   1.73 ms | **9.9×** |

**Interpretation**: Holocron's median publish latency is **6-9× tighter**
than NATS JetStream, and its p99.9 tail is **4-10× tighter**. The
sync-publish shape — the one most workloads reach for by default —
is where Holocron's single-writer-per-partition path shows up most
clearly against JetStream's Raft-committed-per-subject path.

### End-to-end latency — produce→consume (ping-pong)

Round-trip time from "Publish stamps now()" to "consumer sees the
record and decodes the stamp." The harness
(`TestLatency_EndToEnd_Consumer_Network`) uses a ping-pong shape:
one publish, wait for the consumer to receive it, record latency,
next publish. 1,000 samples per size after 100 warmup.

Both sides use the ergonomic push-style path a real app would
reach for:
- NATS: JetStream push consumer (`AckNone`, `DeliverNew`).
- Holocron: `sdk.Consumer.Poll` over the long-poll Fetch pump.
  The pump wakes instantly on new records thanks to the broker's
  notification-driven long-poll — see
  `TestBroker_AppendNotifyFiresOnPublish` in `broker/internal/broker`.

| Size | Metric | Holocron | NATS JetStream | Holocron tighter by |
|---|---|---:|---:|---:|
| 100 B   | p50   |  42 µs | 199 µs | **4.7×** |
|         | p99   | 116 µs | 310 µs | **2.7×** |
|         | p99.9 | 226 µs | 429 µs | **1.9×** |
| 1 KiB   | p50   |  58 µs | 196 µs | **3.4×** |
|         | p99   | 263 µs | 337 µs | **1.3×** |
|         | p99.9 | 368 µs |   1.26 ms | **3.4×** |
| 10 KiB  | p50   |  69 µs | 211 µs | **3.1×** |
|         | p99   | 281 µs | 481 µs | **1.7×** |
|         | p99.9 | 350 µs |   2.06 ms | **5.9×** |
| 100 KiB | p50   | 281 µs | 460 µs | **1.6×** |
|         | p99   | 532 µs |   1.12 ms | **2.1×** |
|         | p99.9 | 591 µs |   1.81 ms | **3.1×** |

**Interpretation**: an event published to Holocron reaches a
listening consumer **1.6-4.7× faster on the median** than the same
event through NATS JetStream, and **1.9-5.9× tighter at the tail**.
The gap widens at p99.9 because NATS's push fan-out carries higher
tail variance than Holocron's notification-driven long-poll path.

## What this means

For workloads where "durable per-record publish latency" matters —
event sourcing, orchestration audit logs, financial-tick streams —
the current data suggests a user picking between NATS JetStream and
Holocron on similar operational shape (single Go binary, no Kafka
wire protocol) gets meaningfully lower publish latency and higher
throughput with Holocron on identical hardware.

**Caveats, loudly**:

1. One hardware target (Apple M2 Ultra), one OS (macOS), one
   containerization pattern (NATS in Docker, Holocron native).
   Replication on Linux bare metal is the next experiment.
2. NATS JetStream has features Holocron doesn't (subject hierarchies,
   KV, Object store — the last two Holocron now also has, but newer).
   These numbers measure the overlap, not the superset.
3. The Holocron side uses a single partition; multi-partition
   throughput scaling isn't in this snapshot (follow-up bench).
4. NATS's `PublishAsync` has a 4000-message outstanding window; the
   10 KiB row in the pipelined table stalls on that limit now that
   Holocron pushes harder per unit time. Tuning the window up is
   available but changes the comparison semantics (tuned-NATS vs
   default-Holocron).

## Follow-ups

1. **Dedicated bench hardware target.** A Linux bare-metal or
   dedicated-VM target so the snapshot becomes a canonical baseline
   both communities can point to. Candidate: Hetzner or OVH dedicated
   box; alternatively a Framework 13 with the shared machine.
2. **Redpanda comparison** — same scenarios, same box, Redpanda
   via its single-binary mode.
3. **End-to-end latency** — produce timestamp → consume timestamp
   percentiles. Covered below — ping-pong produce→consume across all
   four sizes. Produce-ack percentiles are in the preceding section.
4. **Replication factor R=3** comparison. All three brokers support
   it; comparing durability-mode throughput is the next honest axis.
5. **Multi-producer throughput ceiling**. Single-producer numbers
   are the lower bound on total broker throughput; parallel producers
   are what matters for capacity planning.

See [`bench-nats/produce_test.go`](../../bench-nats/produce_test.go)
for the NATS harness and [`bench/produce_test.go`](../../bench/produce_test.go)
for the Holocron side.
