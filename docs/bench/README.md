# Benchmarks

This directory is where measured performance results live. The
benchmark code is in [`bench/`](../../bench/); run it with:

```
make bench           # all scenarios, stdout, 5s per bench
make bench-json      # machine-readable (go test -json)
make publish-bench   # full matrix → dated report in reports/
```

Results are machine-dependent — the inline snapshot below is a
single data point from a developer workstation, not a canonical
baseline. For published numbers that external material can cite,
run `make publish-bench` on a host matching [`HARDWARE.md`](HARDWARE.md);
the dated output in [`reports/`](reports/) carries full hardware +
Go + git context so readers a year from now can tell exactly what
box the numbers came off of.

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

## Snapshot (2026-12-06, Apple M2 Ultra, darwin/arm64)

Representative numbers from `make bench` on a developer laptop.
**Not** a canonical baseline — do not cite these for comparisons.

```
goos: darwin
goarch: arm64
pkg: github.com/jedi-knights/holocron/bench
cpu: Apple M2 Ultra

BenchmarkProduce_Inproc/100B-24          155.8 ns/op     641.84 MB/s
BenchmarkProduce_Inproc/1024B-24         164.7 ns/op    6215.78 MB/s
BenchmarkProduce_Inproc/10240B-24        175.5 ns/op   58348.64 MB/s
BenchmarkProduce_Inproc/102400B-24       158.7 ns/op  645277.16 MB/s

BenchmarkProduce_Network/100B-24          25793 ns/op       3.88 MB/s
BenchmarkProduce_Network/1024B-24         26864 ns/op      38.12 MB/s
BenchmarkProduce_Network/10240B-24        31197 ns/op     328.23 MB/s
BenchmarkProduce_Network/102400B-24       58235 ns/op    1758.40 MB/s

BenchmarkProduceBatch_Network/100B-24      57952 ns/op    172.56 MB/s
BenchmarkProduceBatch_Network/1024B-24     91649 ns/op   1117.31 MB/s
BenchmarkProduceBatch_Network/10240B-24   316988 ns/op   3230.41 MB/s
BenchmarkProduceBatch_Network/102400B-24 3470615 ns/op   2950.49 MB/s

BenchmarkProduceLinger_Network/100B-24          249.1 ns/op      401.42 MB/s
BenchmarkProduceLinger_Network/1024B-24         343.6 ns/op     2980.20 MB/s
BenchmarkProduceLinger_Network/10240B-24       1861   ns/op     5501.93 MB/s
BenchmarkProduceLinger_Network/102400B-24     18479   ns/op     5541.29 MB/s

BenchmarkFetch_Inproc/100B-24             651.2 ns/op     153.56 MB/s
BenchmarkFetch_Inproc/1024B-24            654.5 ns/op    1564.47 MB/s
BenchmarkFetch_Inproc/10240B-24           672.1 ns/op   15235.39 MB/s
BenchmarkFetch_Inproc/102400B-24          698.0 ns/op  146694.88 MB/s

BenchmarkFetch_Network/100B-24            34214 ns/op       2.92 MB/s
BenchmarkFetch_Network/1024B-24           46450 ns/op      22.05 MB/s
BenchmarkFetch_Network/10240B-24          53327 ns/op     192.02 MB/s
BenchmarkFetch_Network/102400B-24        130044 ns/op     787.43 MB/s

BenchmarkFetchBatch_Network/100B-24        83874 ns/op     119.23 MB/s
BenchmarkFetchBatch_Network/1024B-24      176141 ns/op     581.35 MB/s
BenchmarkFetchBatch_Network/10240B-24     809665 ns/op    1264.72 MB/s
BenchmarkFetchBatch_Network/102400B-24   6257050 ns/op    1636.55 MB/s

BenchmarkConsumerPoll_Assign_Network/100B-24       945.1 ns/op    105.81 MB/s
BenchmarkConsumerPoll_Assign_Network/1024B-24     1876   ns/op    545.84 MB/s
BenchmarkConsumerPoll_Assign_Network/10240B-24    9702   ns/op   1055.50 MB/s
BenchmarkConsumerPoll_Assign_Network/102400B-24  79870   ns/op   1282.09 MB/s

BenchmarkConsumerPoll_Group_Network/100B-24       1125   ns/op     88.88 MB/s
BenchmarkConsumerPoll_Group_Network/1024B-24      1848   ns/op    554.07 MB/s
BenchmarkConsumerPoll_Group_Network/10240B-24     9744   ns/op   1050.94 MB/s
BenchmarkConsumerPoll_Group_Network/102400B-24   78041   ns/op   1312.13 MB/s

BenchmarkConsumerGroup_JoinLatency_Network-24    563599 ns/op
```

**Observations worth noting** (not publishable without replication):

- **Produce single-record sync** is RTT-dominated below 10 KiB — 26 µs
  per call at 100 B on loopback, growing to 58 µs at 100 KiB where
  bytes start to dominate.
- **Produce batching** (`PublishBatch`, 100 records/call) hits
  **~3.2 GB/s** at 10 KiB records and holds ~3.0 GB/s at 100 KiB —
  the throughput ceiling for a single producer on a single
  connection.
- **Linger-driven produce** (SDK producer's auto-batching path) hits
  **~5.5 GB/s** at 10 KiB with 5-record in-flight pipelining —
  now exceeds explicit batch calls because the zero-copy decode
  (#102) eliminated the per-record memcpy on the server side.
- **Fetch batching** scales from 119 MB/s at 100 B records (per-call
  overhead dominates) to **1.6 GB/s at 100 KiB × 100 records** —
  now allocation-proportional after the FetchResponse encode-presize
  fix (previously inflated 13× for large records).
- **`sdk.Consumer.Poll` steady-state** is ~1-10 µs per record
  depending on size, dominated by SDK pump amortization rather than
  per-Poll RTT (Poll(1) reads from the prefetch queue).
- **Group mode is essentially free at steady state**: `WithGroup`
  Poll latencies match Assign mode within noise. Heartbeat runs on
  its own goroutine and doesn't block the pump.
- **Group join is a 564 µs one-shot cost**: TCP dial + handshake +
  JoinGroup + first Poll. Roughly 20× a single-record publish RTT,
  which tracks (dial + 2 round trips for group coordination).
- **Inproc numbers are only meaningful as upper bounds**; they don't
  copy record bytes, so the "MB/s" is not a storage-write rate.
  Inproc Produce (156 ns/op) reflects pure broker-core append cost
  after the 2026-12-05 `time.Now()` hoist on the non-idempotent
  path; inproc Fetch (~670 ns/op) carries the storage-read + record
  allocation.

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
Numbers for single-node vs 3-node Raft cluster — the cost of durability-
with-quorum on today's implementation — live in
[`vs-cluster.md`](vs-cluster.md).
Three-way, R=3 cross-system comparison (Holocron `--cluster`, NATS
JetStream `Replicas: 3`, Redpanda `--replicas 3`) is scaffolded in
[`vs-cluster-r3.md`](vs-cluster-r3.md) — the compose, bench extensions,
and orchestration are in; the run is waiting on a canonical bench target.

## What's missing (Wave 5 follow-up)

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
