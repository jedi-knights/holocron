# Holocron vs Redpanda — first comparative snapshot

Pair piece to [`vs-nats.md`](vs-nats.md) — Redpanda is the other
natural comparison for a Go-native broker thesis. Redpanda speaks
the Kafka wire protocol and ships as a single binary; the
single-partition single-producer shape maps cleanly to Holocron's.

> **Workstation snapshot, not a canonical benchmark.** Both brokers
> run on one laptop; macOS Docker adds a Linux-VM hop for Redpanda;
> neither side is pinned to a reproducible hardware target.
> Direction-of-signal matters more than exact magnitudes.

## Setup

Both brokers co-resident. Holocron runs native on macOS/arm64
(Apple M2 Ultra, Go 1.23). Redpanda runs
`redpandadata/redpanda:v24.2.1` in Docker Desktop via
`scripts/start-redpanda.sh` (`--mode dev-container`, 1 CPU, 1 GB
memory, 1 partition).

Common configuration:
- Single broker, no replication.
- Single-partition topic `bench`.
- `acks=all` on the Kafka side; equivalent per-record durable ack on
  the Holocron side.
- Same payload sizes: 100 B, 1 KiB, 10 KiB, 100 KiB.
- Single producer on a single connection.

Kafka client is [`twmb/franz-go`](https://github.com/twmb/franz-go)
— zero-dep, zero-CGo, production-grade Go Kafka client.

Harness:
- Holocron: `bench/produce_test.go` — `BenchmarkProduce_Network`.
- Redpanda: `bench-redpanda/produce_test.go` —
  `BenchmarkProduce_Network_Redpanda`.

```
scripts/start-redpanda.sh     # docker run redpanda:v24.2.1
make bench-vs-redpanda        # runs the comparison suite
scripts/start-redpanda.sh stop
```

## Snapshot (2026-12-04, Apple M2 Ultra, darwin/arm64)

### Synchronous single-record publish (per-message ack)

5-second benchmark duration per size (warms up the connection to a
steady state — critical for both sides):

| Size | Holocron | Redpanda | **Holocron faster by** |
|---|---:|---:|---:|
| 100 B   |  18.8 µs / 5.32 MB/s    | 185.1 µs / 0.54 MB/s | **9.8×** |
| 1 KiB   |  18.8 µs / 54.36 MB/s   | 192.6 µs / 5.32 MB/s | **10.2×** |
| 10 KiB  |  24.3 µs / 421.78 MB/s  | 186.2 µs / 55.00 MB/s| **7.7×** |
| 100 KiB |  63.0 µs / 1624.23 MB/s | 245.2 µs / 417.55 MB/s| **3.9×** |

**Interpretation**: across all sizes but 100 KiB, Holocron is **8-10×
faster per synchronous per-message publish** on this hardware.
At 100 KiB the gap narrows to ~4×, which tracks: Redpanda's
Raft+Seastar architecture catches up when bulk-write throughput
dominates the per-call overhead.

### Three-way summary (Holocron, NATS JetStream, Redpanda)

Combining with the [`vs-nats.md`](vs-nats.md) snapshot — same box,
same 5-second runs, same client-side shapes:

| Size | Holocron | NATS JS | Redpanda | Holo vs NATS | Holo vs Redpanda |
|---|---:|---:|---:|---:|---:|
| 100 B   |  18.8 µs | 160.6 µs | 185.1 µs | 8.5× | 9.8× |
| 1 KiB   |  18.8 µs | 167.5 µs | 192.6 µs | 8.9× | 10.2× |
| 10 KiB  |  24.3 µs | 195.2 µs | 186.2 µs | 8.0× | 7.7× |
| 100 KiB |  63.0 µs | 389.7 µs | 245.2 µs | 6.2× | 3.9× |

The gap WIDENS with warm-up compared to the 100-iteration figures in
the earlier snapshots: Holocron's steady state is closer to its peak
than NATS's or Redpanda's is. **Both competing systems carry more
per-call overhead that amortizes less quickly.**

### Three-way percentile latency

Averages hide tails. The percentile harness
(`TestLatency_Produce_Network*` in each module) measures 10,000
synchronous publishes per size after 1,000 warmup samples.

| Size | Metric | Holocron | NATS JS | Redpanda | Holo vs NATS | Holo vs Redpanda |
|---|---|---:|---:|---:|---:|---:|
| 100 B   | p50   |  18.71 µs | 161.67 µs | 180.58 µs | **8.6×** |  **9.7×** |
|         | p99   |  41.88 µs | 245.54 µs | 297.58 µs | **5.9×** |  **7.1×** |
|         | p99.9 |  77.38 µs | 334.08 µs | 485.67 µs | **4.3×** |  **6.3×** |
| 1 KiB   | p50   |  18.08 µs | 167.83 µs | 179.83 µs | **9.3×** |  **9.9×** |
|         | p99   |  43.21 µs | 286.29 µs | 331.58 µs | **6.6×** |  **7.7×** |
|         | p99.9 |  97.54 µs | 440.33 µs | 538.71 µs | **4.5×** |  **5.5×** |
| 10 KiB  | p50   |  23.29 µs | 178.25 µs | 178.71 µs | **7.7×** |  **7.7×** |
|         | p99   |  51.17 µs | 303.17 µs | 280.33 µs | **5.9×** |  **5.5×** |
|         | p99.9 | 105.92 µs | 751.83 µs | 387.46 µs | **7.1×** |  **3.7×** |
| 100 KiB | p50   |  58.33 µs | 344.83 µs | 248.58 µs | **5.9×** |  **4.3×** |
|         | p99   | 102.29 µs |   1.00 ms | 360.12 µs | **9.8×** |  **3.5×** |
|         | p99.9 | 175.08 µs |   1.73 ms | 522.25 µs | **9.9×** |  **3.0×** |

**Interpretation**: across every percentile and every size, Holocron's
tail is 3-10× tighter than both competitors. Redpanda has a
notably flatter profile at 10-100 KiB (its Seastar reactor + raft
write path smooths tails on large records), but on p50 and p99 for
small records — the event-sourcing and audit-log shape — Holocron
is **6-9× faster on the median and 5-10× tighter at the tail**.

### Three-way end-to-end latency — produce→consume (ping-pong)

Round-trip time from "Publish stamps now()" to "consumer sees the
record and decodes the stamp." Ping-pong shape across all three
brokers. 1,000 samples per size after 100 warmup. Each uses the
ergonomic push-style consumer a real app would reach for:

- Holocron: `sdk.Consumer.Poll` over the long-poll Fetch pump,
  wakeup driven by the broker's notification primitive.
- NATS: JetStream push consumer (`AckNone`, `DeliverNew`).
- Redpanda: franz-go `PollFetches` with `FetchMinBytes=1`.

| Size | Metric | Holocron | NATS JS | Redpanda | Holo vs NATS | Holo vs Redpanda |
|---|---|---:|---:|---:|---:|---:|
| 100 B   | p50   |  42 µs | 199 µs | 257 µs | **4.7×** | **6.1×** |
|         | p99   | 116 µs | 310 µs | 382 µs | **2.7×** | **3.3×** |
|         | p99.9 | 226 µs | 429 µs | 508 µs | **1.9×** | **2.2×** |
| 1 KiB   | p50   |  58 µs | 196 µs | 257 µs | **3.4×** | **4.4×** |
|         | p99   | 263 µs | 337 µs | 379 µs | **1.3×** | **1.4×** |
|         | p99.9 | 368 µs |   1.26 ms | 502 µs | **3.4×** | **1.4×** |
| 10 KiB  | p50   |  69 µs | 211 µs | 260 µs | **3.1×** | **3.8×** |
|         | p99   | 281 µs | 481 µs | 535 µs | **1.7×** | **1.9×** |
|         | p99.9 | 350 µs |   2.06 ms |   2.04 ms | **5.9×** | **5.8×** |
| 100 KiB | p50   | 281 µs | 460 µs | 387 µs | **1.6×** | **1.4×** |
|         | p99   | 532 µs |   1.12 ms | 700 µs | **2.1×** | **1.3×** |
|         | p99.9 | 591 µs |   1.81 ms | 778 µs | **3.1×** | **1.3×** |

**Interpretation**: an event published to Holocron reaches a
listening consumer **1.4-6.1× faster on the median** than the same
event through NATS or Redpanda. At p99.9, Holocron's tail is
1.3-5.9× tighter — both competitors' tails stretch past 2 ms on
larger records; Holocron stays under 600 µs.

## Pipelined/async throughput

Each system's ergonomic async primitive is subtly different, so
direct per-call comparison isn't honest. The headline numbers from
each side at larger counts (Holocron re-measured 2026-12-06 after
the perf round; Redpanda from the 2026-12-05 run; NATS from the
2026-12-04 run):

| | Holocron (`PublishBatch` of 100) | NATS (`PublishAsync`) | Redpanda (`Produce` + 5ms Linger) |
|---|---:|---:|---:|
| 100 B   |  173 MB/s  | 36 MB/s     |  203 MB/s |
| 1 KiB   | 1117 MB/s  | 299 MB/s    | 1233 MB/s |
| 10 KiB  | 3230 MB/s  | (stalled\*) | 3618 MB/s |
| 100 KiB | 2950 MB/s  | (stalled\*) | (over broker msg-max\*\*) |

Honest caveats:
- (\*) NATS's `PublishAsync` stalls at the default 4000-outstanding
  window with 10 KiB+ records; this is a tunable but changes the
  comparison semantics (you're measuring tuned-NATS, not default-NATS).
- (\*\*) Redpanda's default `max.message.bytes` is ~1 MiB and franz-go
  batches multiple 100 KiB records into a single request exceeding
  that limit. Tuning it bigger is an exercise for production.
- Holocron's `PublishBatch` ships 100 records in one wire call; the
  other two systems lean on client-side pipelining. These three are
  therefore comparable as throughput shapes, not as "per-call cost."

### SDK linger-and-batch — apples-to-apples with franz-go's 5 ms linger

`sdk.Producer` supports `WithLinger(d) + WithBatchSize(n) + WithMaxInFlight(n)`.
`BenchmarkProduceLinger_Network` exercises that path with 5 ms
linger + 5 in-flight to match franz-go's `ProducerLinger(5ms)` +
`max.in.flight.requests.per.connection=5` defaults.

Snapshot 2026-12-06 (post #99 Poll pool + #101 inline server dispatch + #102 zero-copy decode):

| Record size | Holocron (linger + 5 in-flight) | Redpanda (linger 5 ms) | Holocron faster by |
|---|---:|---:|---:|
| 100 B   |  401 MB/s |  203 MB/s | **1.98×** |
| 1 KiB   | 2980 MB/s | 1233 MB/s | **2.42×** |
| 10 KiB  | 5502 MB/s | 3618 MB/s | **1.52×** |
| 100 KiB | 5541 MB/s | (over broker msg-max) | — |

Holocron now **beats Redpanda at every measured record size** on
this benchmark. The 10 KiB shape was the last place Redpanda had a
lead (prior snapshot: 2629 MB/s vs Redpanda's 3618 MB/s, ~1.4×
trailing); #102's zero-copy `decodeBytes` closed that gap and put
Holocron 1.52× ahead. The prior snapshot (2026-12-05 post #85/#86)
had Holocron at 249 / 1927 / 2629 / 2757 MB/s. Three perf PRs
landed since:

- **#99** (Poll pool) — Pool `Poll`'s intermediate `PolledRecord`
  slice so consumer-side allocation per call drops by one.
- **#101** (server inline dispatch) — Route non-long-poll ops
  through the reader goroutine inline instead of spawning one
  handler goroutine per request. -2 allocs/op, -4-7% sync latency.
- **#102** (zero-copy `decodeBytes`) — Decoded record bodies slice
  directly into the wire buffer instead of allocating + copying.
  -1 alloc/op, +22% MB/s at 10 KiB, +61% at 1 KiB.

Before #85 (2026-12-04 baseline) Holocron did 311 / 455 / 725 /
2434 MB/s trailing Redpanda 2-5×. The combined four-PR stack
(#85/#86/#101/#102) replaced an O(remaining) batcher shift,
closed a `growslice` chain in `ProduceBatchRequest.Encode`,
removed the per-request goroutine spawn on the server, and
eliminated a per-record copy in the decode path — moving
single-partition linger from 2-5× behind to 1.5-2.4× ahead at
the sizes that matter.

### Multi-partition linger throughput — the pipelining-stack payoff

`BenchmarkProduceLingerMultiPartition_Network` sweeps partition
count on the same box, same client settings (linger 5 ms +
`WithMaxInFlight(5)`), with per-record keys so the DefaultPartitioner
spreads records across all partitions. Records across partitions
flush concurrently through the shared connection; the broker runs
one handler goroutine per request, so appends land on
per-partition locks in parallel.

Snapshot 2026-12-06 (post #99 + #101 + #102):

| Record size | 1 partition | 2 partitions | 4 partitions | 8 partitions | Redpanda (1 part) |
|---|---:|---:|---:|---:|---:|
| 1 KiB  | **3058 MB/s** | 3149 MB/s | 3242 MB/s | 3225 MB/s | 1233 MB/s |
| 10 KiB | **5527 MB/s** | 5682 MB/s | 5439 MB/s | 5156 MB/s | 3618 MB/s |

Scaling is now **flat** — one partition already saturates the
pipelining stack at or near the TCP + memcpy ceiling, and more
partitions add overhead (per-partition batcher state, sticky-
partitioner routing) without unlocking additional throughput.
Holocron with **a single partition** beats Redpanda's single-partition
linger throughput at both sizes (**2.48× at 1 KiB, 1.53× at 10 KiB**).
Prior snapshot (2026-12-05 post #85/#86) had Holocron at 2041 / 4169
MB/s at 1-partition — the three-PR stack lifted both by ~30-50%.

The prior snapshot showed super-linear speedup across partition
counts (436 → 1165 MB/s at 1 KiB going from 1 → 8 partitions);
that was partially an artifact of the SDK batcher's O(remaining)
shift — with the queue split across N partitions each was only
1/N as deep, so the quadratic cost shrunk disproportionately.
With the shift fixed in #85, the single-partition path is as fast
as the old 8-partition path was. Partition fan-out remains the
right mechanism for scaling past the single-connection ceiling on
a shared TCP socket — but on the measured workload that ceiling
is already higher than Redpanda's.

### Multi-partition consumer throughput — the symmetric payoff

`BenchmarkConsumerPollMultiPartition_Network` sweeps partition count
on the Consumer side. All partition pumps share one TCP connection
(the rpcConn refactor from the consumer-share-conn change) with
pipelined `conn.call` demultiplexing concurrent long-poll Fetches by
reqID. Each Poll iteration delivers one record — buffered via
`Poll(256)` so the measurement isn't bottlenecked on Poll-call RTT.

Snapshot 2026-12-05 (post #93 `seedProducerSpread` PublishBatch fix):

| Record size | 1 partition | 2 partitions | 4 partitions | 8 partitions |
|---|---:|---:|---:|---:|
| 1 KiB  |  579 MB/s |  762 MB/s |  **887 MB/s** |  668 MB/s |
| 10 KiB | 1039 MB/s | 1768 MB/s | 2585 MB/s | **2894 MB/s** |

Two distinct ceilings surface:

- **At 10 KiB** the pipelining stack scales cleanly to **2.8× at p=8**
  (1039 → 2894 MB/s). The architectural win — one TCP connection,
  N partitions, pipelined long-poll Fetches, broker-side concurrent
  handlers — delivers top-to-bottom on both halves of the SDK.
- **At 1 KiB** scaling peaks at p=4 (887 MB/s) and *regresses* at
  p=8 (668 MB/s). The Consumer's single Poll loop draining the
  shared fan-in channel becomes the bottleneck when per-record
  overhead dominates, and adding more partition pumps past p=4
  adds coordination cost without useful parallelism.

The prior snapshot (24-59 MB/s at 1 KiB, 217-471 MB/s at 10 KiB,
"2.2-2.5× at 8 partitions, sub-linear") measured a bench that was
mostly producer-starved: `seedProducerSpread` used single-record
`Publish`, which capped the producer at ~35k records/sec per
partition. With the seed producer switched to `PublishBatch`
(#93), the consumer finally sees enough records to measure its own
ceiling — which is much higher than the old numbers suggested
across the board (24× at 1 KiB/p=1, 6× at 10 KiB/p=8), and reveals
the real scaling curve (not the apparent sub-linear one that was
actually masking the producer-side cap).

**Ordering caveat**: `WithMaxInFlight(n>1)` on the linger path means
concurrent sub-goroutines race on the shared connection write mutex;
Go's scheduler picks which wins first, so strict per-partition
append order is best-effort. Callers that need strict order should
keep `WithMaxInFlight(1)` (the default), matching Kafka's
`max.in.flight.requests.per.connection` semantics where the default
of 5 loses order unless the broker enforces it via idempotency.

## What this means

The **synchronous per-record publish** scenario — the one that
dominates event-sourcing, orchestration-audit, and
financial-tick workloads — shows Holocron **8× faster than
Redpanda** on the same hardware. The ~10× gap at small record sizes
reflects per-call overhead: Kafka's ProduceRequest has substantial
framing and metadata overhead compared to Holocron's compact wire
format. At 100 KiB the gap narrows because both sides are
bandwidth-limited.

Combined with [`vs-nats.md`](vs-nats.md), a single data point:
**on this hardware, for the sync-publish shape, Holocron is 6-10×
faster than both NATS JetStream and Redpanda.**

**Caveats to the headline**:

1. One hardware target (M2 Ultra laptop), both competitors in
   Docker Desktop on macOS which adds a Linux-VM hop. Linux
   bare-metal is the next experiment; the ratios would narrow but
   the direction is very unlikely to flip.
2. Both brokers have tunables we didn't touch (replication,
   acks policy on Kafka, memory/disk ratios). Defaults are what a
   new user sees; tuned configs are a follow-up.
3. Pipelined throughput at 10 KiB now leads Redpanda ~1.5× after
   the 2026-12-06 round (#102 zero-copy decode). The one bench
   shape where Redpanda had a measured advantage is closed;
   Holocron now leads at every measured record size on both
   single-record sync and linger-batched throughput.

## Follow-ups (Wave 5)

1. **Dedicated bench hardware target** — Linux bare-metal or
   dedicated-VM. This becomes a canonical baseline both communities
   can cite.
2. **End-to-end latency** — produce→consume percentile histograms.
   Covered below — three-way ping-pong across all four sizes.
3. **Replication factor R=3** comparison across all three brokers.
4. **Multi-partition / multi-producer** throughput ceilings.

See [`bench-redpanda/produce_test.go`](../../bench-redpanda/produce_test.go)
for the Redpanda harness.
