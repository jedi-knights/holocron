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

| Scenario | What it answers |
|---|---|
| `BenchmarkProduce_Inproc/<size>` | **Upper bound**: broker ingest + storage append with no network, serialization, or TLS. A deployment can never exceed this on the same hardware. |
| `BenchmarkProduce_Network/<size>` | Realistic single-record publish over TCP: handshake once, then tight-loop Publish. Dominated by RTT at small record sizes, by bytes at large. |
| `BenchmarkProduceBatch_Network/<size>` | Batched publish (100 records per `PublishBatch` call). Throughput ceiling for a single producer on a single connection. |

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
```

**Observations worth noting** (not publishable without replication):

- Single-record network publish at 100 B is **RTT-dominated** (94 µs /
  request on loopback); at 100 KiB the bytes dominate (131 µs for a
  100 KiB record = 781 MB/s payload throughput).
- Batching (100 records/call) buys **~55×** throughput improvement
  at 100 B records — a working implication for any SDK's
  high-throughput producer.
- Inproc numbers are only meaningful as upper bounds; they don't
  copy record bytes, so the "MB/s" is not a storage-write rate.

## What's missing (Wave 5 follow-up)

- **Fetch / consumer-group** benchmarks (throughput + end-to-end latency).
- **Percentile latency**: p50/p95/p99/p99.9 at steady state — Go's
  `testing.B` reports mean/op, not percentiles. Needs a custom harness.
- **TLS on vs off**.
- **Compacted-topic** throughput (KV + Object store workloads).
- **Comparative runs** vs NATS JetStream and Redpanda on identical
  hardware with identical client shapes. This is what makes the
  CLAUDE.md thesis measurably true.

See [`bench/produce_test.go`](../../bench/produce_test.go) for the
current scenarios; follow-up benches land as separate files.
