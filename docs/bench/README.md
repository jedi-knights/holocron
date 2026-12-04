# Benchmarks

This directory is where measured performance results live. The
benchmark code is in [`bench/`](../../bench/); run it with:

```
make bench           # all scenarios, stdout, 5s per bench
make bench-json      # machine-readable (go test -json)
```

Results are machine-dependent — the numbers below are a single data
point from a developer workstation, not a canonical baseline.
Publishing comparative numbers against NATS JetStream and Redpanda
(per the [Wave 5 roadmap line](../roadmap.md#wave-5--hardening-continuous))
needs a reproducible hardware target; that's follow-up work.

## What the scenarios measure

**Produce side** (writer throughput + latency):

| Scenario | What it answers |
|---|---|
| `BenchmarkProduce_Inproc/<size>` | **Upper bound**: broker ingest + storage append with no network, serialization, or TLS. A deployment can never exceed this on the same hardware. |
| `BenchmarkProduce_Network/<size>` | Realistic single-record publish over TCP: handshake once, then tight-loop Publish. Dominated by RTT at small record sizes, by bytes at large. |
| `BenchmarkProduceBatch_Network/<size>` | Batched publish (100 records per `PublishBatch` call). Throughput ceiling for a single producer on a single connection. |

**Fetch side** (raw RPC reader throughput):

| Scenario | What it answers |
|---|---|
| `BenchmarkFetch_Inproc/<size>` | **Upper bound** for reads: broker fetch cost with no network or decoding. |
| `BenchmarkFetch_Network/<size>` | Single-record Fetch over TCP, `maxRecords=1`. Dominated by RTT at small sizes. |
| `BenchmarkFetchBatch_Network/<size>` | Batched Fetch with `maxRecords=100`. Throughput ceiling for a single reader. |

**Consumer side** (SDK-level, includes pump + position tracking):

| Scenario | What it answers |
|---|---|
| `BenchmarkConsumerPoll_Assign_Network/<size>` | Self-managed `sdk.Consumer` in Assign mode, `Poll(1)` per iteration. Includes the SDK pump's prefetch behavior. |
| `BenchmarkConsumerPoll_Group_Network/<size>` | Same shape in group-coordinated mode (`WithGroup`). Compare against Assign for the steady-state cost of running an active heartbeat. |
| `BenchmarkConsumerGroup_JoinLatency_Network` | One-time cold-join cost: fresh connection → `JoinGroup` → first record delivered. Each iteration is independent. |

Record sizes swept: 100 B, 1 KiB, 10 KiB, 100 KiB.

## Reading the numbers

- **ns/op** — time per operation (lower is better).
- **MB/s** — record-payload throughput. `Produce` bench counts the record value; `ProduceBatch` counts the full batch's bytes. Does not include wire overhead.
- **B/op** / **allocs/op** — memory per op. The inproc path should be
  near-zero allocs; network paths allocate the frame + any
  serialization buffers.

## Snapshot (2026-12-04, Apple M2 Ultra, darwin/arm64)

Representative numbers from `make bench` on a developer laptop.
**Not** a canonical baseline — do not cite these for comparisons.

```
goos: darwin
goarch: arm64
pkg: github.com/jedi-knights/holocron/bench
cpu: Apple M2 Ultra

BenchmarkProduce_Inproc/100B-24          258.8 ns/op     386.47 MB/s
BenchmarkProduce_Inproc/1024B-24         282.1 ns/op    3630.18 MB/s
BenchmarkProduce_Inproc/10240B-24        254.2 ns/op   40288.00 MB/s
BenchmarkProduce_Inproc/102400B-24       251.2 ns/op  407562.19 MB/s

BenchmarkProduce_Network/100B-24          94286 ns/op     1.06 MB/s
BenchmarkProduce_Network/1024B-24         63328 ns/op    16.17 MB/s
BenchmarkProduce_Network/10240B-24       102940 ns/op    99.48 MB/s
BenchmarkProduce_Network/102400B-24      131068 ns/op   781.27 MB/s

BenchmarkProduceBatch_Network/100B-24      172333 ns/op     58.03 MB/s
BenchmarkProduceBatch_Network/1024B-24     269564 ns/op    379.87 MB/s
BenchmarkProduceBatch_Network/10240B-24    803789 ns/op   1273.97 MB/s
BenchmarkProduceBatch_Network/102400B-24  7075507 ns/op   1447.25 MB/s

BenchmarkFetch_Inproc/100B-24             188.8 ns/op     529.80 MB/s
BenchmarkFetch_Inproc/1024B-24            165.4 ns/op    6190.68 MB/s
BenchmarkFetch_Inproc/10240B-24           181.7 ns/op   56365.94 MB/s
BenchmarkFetch_Inproc/102400B-24          133.8 ns/op  765607.48 MB/s

BenchmarkFetch_Network/100B-24           29895 ns/op       3.35 MB/s
BenchmarkFetch_Network/1024B-24          47744 ns/op      21.45 MB/s
BenchmarkFetch_Network/10240B-24         56691 ns/op     180.63 MB/s
BenchmarkFetch_Network/102400B-24       126628 ns/op     808.67 MB/s

BenchmarkFetchBatch_Network/100B-24        52726 ns/op     189.66 MB/s
BenchmarkFetchBatch_Network/1024B-24       95268 ns/op    1074.87 MB/s
BenchmarkFetchBatch_Network/10240B-24     339700 ns/op    3014.42 MB/s
BenchmarkFetchBatch_Network/102400B-24  10792388 ns/op     948.82 MB/s

BenchmarkConsumerPoll_Assign_Network/100B-24       6585 ns/op     15.19 MB/s
BenchmarkConsumerPoll_Assign_Network/1024B-24      6552 ns/op    156.28 MB/s
BenchmarkConsumerPoll_Assign_Network/10240B-24    40484 ns/op    252.94 MB/s
BenchmarkConsumerPoll_Assign_Network/102400B-24  385399 ns/op    265.70 MB/s

BenchmarkConsumerPoll_Group_Network/100B-24        8737 ns/op     11.45 MB/s
BenchmarkConsumerPoll_Group_Network/1024B-24       6330 ns/op    161.76 MB/s
BenchmarkConsumerPoll_Group_Network/10240B-24     42752 ns/op    239.52 MB/s
BenchmarkConsumerPoll_Group_Network/102400B-24   328662 ns/op    311.57 MB/s

BenchmarkConsumerGroup_JoinLatency_Network-24    742279 ns/op
```

**Observations worth noting** (not publishable without replication):

- **Produce 100 B single** is **RTT-dominated** (94 µs / request on
  loopback); at 100 KiB the bytes dominate (131 µs for a 100 KiB
  record = 781 MB/s payload throughput).
- **Produce batching** (100 records/call) buys ~55× throughput
  improvement at 100 B records — a working implication for any SDK's
  high-throughput producer.
- **Fetch batching** peaks at **~3 GB/s** payload throughput at 10 KiB
  records, batch=100; at 100 KiB the per-batch allocation (152 MB per
  call) starts hurting. Suggests a per-batch size target around
  1–10 KiB × 100 records = 100 KiB–1 MiB.
- **`sdk.Consumer.Poll` vs raw Fetch**: Poll at 100 B is **~5× faster**
  per record than raw Fetch (6.5 µs vs 30 µs). The SDK pump prefetches
  batches internally, so each `Poll(1)` reads from a local queue
  rather than issuing an RPC.
- **Group mode is essentially free at steady state**: `WithGroup`
  Poll latencies match Assign mode within noise. Heartbeat runs on
  its own goroutine and doesn't block the pump.
- **Group join is a 742 µs one-shot cost**: TCP dial + handshake +
  JoinGroup + first Poll. Roughly 8× a single-record publish RTT,
  which tracks (dial + 2 round trips for group coordination).
- **Inproc numbers are only meaningful as upper bounds**; they don't
  copy record bytes, so the "MB/s" is not a storage-write rate.

## Percentile-latency scenarios

`testing.B` reports arithmetic mean per operation — useful for
throughput but misleading for latency-sensitive workloads where
tail behavior matters more than average. The `TestLatency_*` tests
under [`bench/latency_test.go`](../../bench/latency_test.go) fire a
fixed sample count (10 K for single-record, 100 batches for
`PublishBatch`) after a 1 K warmup, record per-call latencies, and
report p50 / p95 / p99 / p99.9 / max.

Run with:

```
make bench-latency
```

### Snapshot (2026-12-04, Apple M2 Ultra, darwin/arm64)

Synchronous single-record publish, Holocron:

| Size | p50 | p95 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|---:|
| 100 B   | 18.5 µs | 24.8 µs | 31.1 µs |  79.0 µs | 167.8 µs |
| 1 KiB   | 18.0 µs | 26.1 µs | 32.9 µs |  83.0 µs | 201.1 µs |
| 10 KiB  | 22.8 µs | 34.9 µs | 47.7 µs | 105.1 µs | 180.8 µs |
| 100 KiB | 56.8 µs | 77.9 µs | 92.9 µs | 162.6 µs | 315.1 µs |

Inproc upper bound (no network, no serialization):

| Size | p50 | p95 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|---:|
| 100 B   | 500 ns | 750 ns | 875 ns | 33.7 µs |   1.49 ms |
| 100 KiB | 334 ns | 458 ns | 542 ns | 22.1 µs |   1.03 ms |

**Observations**:

- **Tails are tight**: p99 is ~2× p50 across sizes; p99.9 jumps ~4×
  to ~80 µs on the 100 B/1 KiB rows. The max column catches OS
  scheduler blips (167-315 µs) — single-digit per-run rather than
  systemic.
- **Record size barely moves p50 under 10 KiB**: 18 µs for 100 B,
  18 µs for 1 KiB, 23 µs for 10 KiB. The per-call cost dominates
  until bytes do, at ~10 KiB.
- **Inproc p99.9 surprise**: 22-34 µs. That's one or two OS
  context switches per 1000 calls — normal background noise, not a
  Holocron tail issue.

### End-to-end latency — ping-pong

The `TestLatency_EndToEnd_*` tests measure
produce-timestamp → consume-timestamp round-trip. The producer stamps
`time.Now().UnixNano()` into the first 8 bytes of each record; the
consumer decodes on receipt. Ping-pong shape — one publish, wait for
the consumer to see it, record, next publish — so the number is
single-record end-to-end latency, not pipeline throughput.

Three variants:

- `TestLatency_EndToEnd_Inproc` — producer and consumer both on
  the embedded broker. Upper-bound ceiling, no wire path.
- `TestLatency_EndToEnd_Network` — direct `Transport.Fetch`
  (`MaxWaitMs=0`, busy-polled). Measures the broker + wire floor.
- `TestLatency_EndToEnd_Consumer_Network` — the ergonomic SDK path:
  `sdk.Consumer.Poll` over long-poll Fetch. Thanks to the broker's
  notification-driven long-poll wakeup (`Broker.AppendNotify`), this
  tracks the direct-Fetch ceiling rather than the old 25 ms
  server-side poll tick.

Snapshot (same box as above), SDK Consumer path:

| Size | p50 (Inproc) | p50 (Network) | p99 (Network) | p99.9 (Network) |
|---|---:|---:|---:|---:|
| 100 B   | 2 µs | 42 µs  | 116 µs | 226 µs |
| 1 KiB   | 2 µs | 58 µs  | 263 µs | 368 µs |
| 10 KiB  | 1 µs | 69 µs  | 281 µs | 350 µs |
| 100 KiB | 1 µs | 281 µs | 532 µs | 591 µs |

Comparative end-to-end numbers vs NATS JetStream and Redpanda live in
[`vs-nats.md`](vs-nats.md) and [`vs-redpanda.md`](vs-redpanda.md).

## What's missing (Wave 5 follow-up)

- **Cluster-mode notify**: the Raft FSM apply path does not yet fire
  `AppendNotify`, so followers' long-poll Fetch falls back to the
  MaxWaitMs ceiling. Wiring the broker into the FSM closes that gap.
- **TLS on vs off**.
- **Compacted-topic** throughput (KV + Object store workloads).
- **Multi-partition** consumer-group throughput (how linearly does
  group-coordinated consumption scale across partitions?).
- **Comparative runs** vs NATS JetStream and Redpanda on identical
  hardware with identical client shapes. This is what makes the
  CLAUDE.md thesis measurably true.

See [`bench/produce_test.go`](../../bench/produce_test.go),
[`bench/fetch_test.go`](../../bench/fetch_test.go), and
[`bench/consume_test.go`](../../bench/consume_test.go) for the
current scenarios; follow-up benches land as separate files.
