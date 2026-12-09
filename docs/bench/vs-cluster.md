# Holocron single-node vs 3-node Raft cluster

[`vs-nats.md`](vs-nats.md) and [`vs-redpanda.md`](vs-redpanda.md)
compare Holocron against two external brokers in **single-node,
replicas=1** mode. Those numbers are the per-record publish ceiling.
Production deployments that want durability-with-quorum pay a Raft
replication overhead on every write — that overhead has been
unmeasured on this project until now.

This page measures it on the single axis we can measure honestly on
this laptop: **Holocron against itself.** Single-node direct-append
path vs 3-node Raft-committed path, same binary, same hardware, same
bench harness.

> **Workstation snapshot, not a canonical benchmark.** Both configurations
> run as **native macOS/arm64 `holocrond` binaries** on one laptop —
> no containerization on either side, so the single-vs-cluster delta
> reflects Raft overhead with no VM-hop bias. Absolute numbers are still
> machine-dependent. Publish-grade comparative numbers against NATS and
> Redpanda with R=3 will come from the dedicated Linux bench target
> listed in `vs-nats.md`'s follow-ups.

## Setup

Both profiles start from the same `./bin/holocrond` binary. The only
differences are command-line flags and port layout:

- **Single-node** — `holocrond --data-dir <tmp> --listen 127.0.0.1:19092`.
  Disk-backed, no clustering flags. Direct append per publish; no
  Raft log.
- **3-node cluster** — three `holocrond` processes with `--cluster` and
  a shared `--peers` list. `n1` passes `--bootstrap`; `n2` and `n3`
  join. Wire ports `127.0.0.1:19091` / `:19092` / `:19093`; Raft ports
  `:19191` / `:19192` / `:19193`. Each process writes to its own
  `mktemp -d` data dir. The bench client dials `:19092` (n2) — not
  necessarily the leader — so each publish exercises the full
  leader-forwarding path a real client would hit.

The ports are offset by `+10000` from the defaults so the bench run
never collides with any local `holocrond` or docker-compose instance
a developer may have running.

The bench harness acquired an `HOLOCRON_BENCH_ADDR` escape hatch
(`bench/transport_test.go`'s `openBenchTransport`): when the env var
is set, every `*_Network` benchmark dials that address instead of
starting an in-process broker. That is how the same scenarios serve
both the in-tree embedded comparisons and this external-broker one.

Orchestration lives in
[`scripts/bench-single-vs-cluster.sh`](../../scripts/bench-single-vs-cluster.sh):
build the image, bring up `--profile single`, wait for `:9092`, run
the bench subset, tear down, repeat for `--profile cluster`.

```
./scripts/bench-single-vs-cluster.sh
# → docs/bench/reports/<timestamp>-single-vs-cluster/{single.txt,cluster.txt}
```

Scenarios measured — same subset `vs-nats.md` and `vs-redpanda.md`
quote for Holocron's side, so the delta here slots directly alongside
those pages:

| Scenario | What it measures |
|---|---|
| `BenchmarkProduce_Network/<size>` | Synchronous single-record publish latency |
| `BenchmarkProduceBatch_Network/<size>` | 100-record batched publish throughput (upper-bound for one producer / one connection) |
| `BenchmarkProduceLinger_Network/<size>` | SDK Producer linger (5 ms) + 5-in-flight, the ergonomic default path |
| `TestLatency_Produce_Network/<size>` | 10 K-sample percentile latency harness (p50 / p95 / p99 / p99.9 / max) |

Record sizes: 100 B, 1 KiB, 10 KiB, 100 KiB.

## Pre-fix snapshot (2026-12-08, Apple M2 Ultra, darwin/arm64, native)

Raw bench output: [`reports/2026-12-08T11-36-57Z-single-vs-cluster/`](reports/).
Cluster leader was `n1` (bootstrap); bench dialed `n2`, so every
publish traverses n2 → n1 → quorum (n1 + one of {n2,n3}) → n1 ack →
n2 → client.

**These are the numbers that motivated #233 and #236.** The post-fix
snapshot further down shows the resolved shape after both fixes
landed; everything in this section is preserved as the historical
record of the broken state the engineering change was reacting to.

### Synchronous single-record publish (per-message ack)

One `tr.Publish` per iteration, blocks until durably acked.

| Record size | Single-node | 3-node Raft cluster | **Cluster slower by** |
|---|---:|---:|---:|
| 100 B   | 30.8 µs    | 23.81 ms   | **773×** |
| 1 KiB   | 33.7 µs    | 22.47 ms   | **667×** |
| 10 KiB  | 51.4 µs    | 24.02 ms   | **467×** |
| 100 KiB | 144.1 µs   | 27.58 ms   | **191×** |

### Pipelined batched publish (`PublishBatch`, 100 records / RPC)

One RPC carries 100 records. Each iteration is one such batch.
Payload MB/s counts the whole batch.

| Record size | Single-node (ns/op, MB/s) | 3-node cluster (ns/op, MB/s) | **Throughput ratio** |
|---|---:|---:|---:|
| 100 B   |    99.8 µs / 100 MB/s  |  2.41 s / 0.004 MB/s | **24,000×** |
| 1 KiB   |   323.5 µs / 316 MB/s  |  2.21 s / 0.046 MB/s |  **6,830×** |
| 10 KiB  |   1.85 ms / 554 MB/s   |  2.36 s / 0.43 MB/s  |  **1,278×** |
| 100 KiB |  13.1 ms  / 784 MB/s   |  2.81 s / 3.64 MB/s  |    **215×** |

### SDK linger-and-batch (5 ms linger, 5 in-flight)

The ergonomic SDK path — `sdk.Producer` with `WithLinger(5 ms)`,
`WithMaxInFlight(5)`. Caller fires `SendNoWait` one record at a
time; the SDK coalesces.

| Record size | Single-node | 3-node cluster | **Throughput ratio** |
|---|---:|---:|---:|
| 100 B   |   1.05 µs /  95 MB/s |  22.53 ms / 0.004 MB/s | **21,432×** |
| 1 KiB   |   6.33 µs / 162 MB/s |  21.74 ms / 0.047 MB/s |  **3,437×** |
| 10 KiB  |   76.8 µs / 133 MB/s |  24.02 ms / 0.43 MB/s  |    **313×** |
| 100 KiB |  201.6 µs / 508 MB/s |  28.41 ms / 3.60 MB/s  |    **141×** |

### Percentile latency

`TestLatency_Produce_Network` — 1 K warmup + 10 K measured
synchronous publishes per size, ping-pong shape.

Single-node column is complete. Cluster side completed 100 B and
1 KiB; **10 KiB failed with `leadership lost while committing log`**
partway through (52 s in, after 2 full sizes ≈ 9 min total load),
which then left the cluster in a non-writable state and 100 KiB
failed on `CreateTopic`. Numbers not available means not available
— see the "Leadership loss under sustained load" note below.

| Size | Metric | Single-node | 3-node Raft cluster |
|---|---|---:|---:|
| 100 B   | p50   |  29.25 µs |  22.98 ms |
|         | p95   |  52.21 µs |  28.23 ms |
|         | p99   |  66.50 µs |  52.37 ms |
|         | p99.9 | 148.96 µs |  82.03 ms |
|         | max   | 354.83 µs | 272.65 ms |
| 1 KiB   | p50   |  33.00 µs |  26.40 ms |
|         | p95   |  86.92 µs |  34.78 ms |
|         | p99   | 124.96 µs |  41.23 ms |
|         | p99.9 | 238.08 µs |  81.52 ms |
|         | max   |  10.03 ms | 102.96 ms |
| 10 KiB  | p50   |  81.88 µs | leadership lost — see below |
|         | p95   | 215.79 µs | — |
|         | p99   | 277.75 µs | — |
|         | p99.9 |   2.74 ms | — |
|         | max   |   3.26 ms | — |
| 100 KiB | p50   | 200.58 µs | cluster unwritable — see below |
|         | p95   | 778.17 µs | — |
|         | p99   |   2.33 ms | — |
|         | p99.9 |   7.94 ms | — |
|         | max   |  36.29 ms | — |

## Post-fix snapshot (2026-12-08, same box, #233 + #236 stacked)

Same bench subset, same hardware, both fixes applied (local merge of
[PR #239](https://github.com/jedi-knights/holocron/pull/239) +
[PR #242](https://github.com/jedi-knights/holocron/pull/242)). 100 KiB
percentile size was skipped this run — the laptop's temp disk filled
up at ~97%; the other three sizes are the critical ones (10 KiB was
the leadership-loss failure point pre-fix) and they cover the shape.

### Synchronous single-record publish (per-message ack)

| Record size | Single-node | 3-node Raft cluster | **Cluster slower by** |
|---|---:|---:|---:|
| 100 B   |  33.2 µs |  278.7 µs | **8.4×** |
| 1 KiB   |  35.8 µs |  291.7 µs | **8.1×** |
| 10 KiB  |  49.8 µs |  382.9 µs | **7.7×** |
| 100 KiB | 114.6 µs |   1.07 ms | **9.4×** |

Pre-fix: 191-773×. Post-fix: 7.7-9.4×. The ratio floor is now set by
the Raft commit + loopback RTT + follower apply, with no per-apply
fsync — essentially the honest "what does durability-with-quorum
cost at the protocol level" number.

### Pipelined batched publish (`PublishBatch`, 100 records / RPC)

| Record size | Single-node | 3-node cluster | **Throughput ratio** |
|---|---:|---:|---:|
| 100 B   |  93.6 µs |  454.8 µs | **4.9×** |
| 1 KiB   | 281.7 µs |   1.20 ms | **4.3×** |
| 10 KiB  |   1.83 ms |   7.79 ms | **4.3×** |
| 100 KiB |  17.58 ms | 182.6 ms  | **10.4×** |

Pre-fix: 215-24,000×. Post-fix: 4.3-10.4×. The 100 KiB row is now
disk-bandwidth-bound on both sides (10 MB/batch at ~55-60 MB/s
loopback-through-stdlib `os.File`) rather than Raft-overhead-bound.

### SDK linger-and-batch (5 ms linger, 5 in-flight)

| Record size | Single-node | 3-node cluster | **Throughput ratio** |
|---|---:|---:|---:|
| 100 B   |   1.16 µs |   3.75 µs | **3.2×** |
| 1 KiB   |   6.70 µs |  36.0 µs | **5.4×** |
| 10 KiB  |  54.0 µs | 364.0 µs | **6.7×** |
| 100 KiB | 255.3 µs |   2.58 ms | **10.1×** |

Pre-fix: 141-21,432×. Post-fix: 3.2-10.1×. 100 B linger at 3.75 µs
means a single SDK producer on a single connection against a 3-node
Raft cluster can land ~270 K small records per second — the regime
where measured comparison against NATS JetStream R=3 and Redpanda
RF=3 becomes a fair fight.

### Percentile latency

`TestLatency_Produce_Network` — same 10 K-sample ping-pong harness.
**No `leadership lost while committing log` events** across the
full run (grep for `stepping down` / `leadership lost` in the log:
zero occurrences); #236's hardened timeouts + async fsync and
#233's batched apply compose cleanly.

| Size | Metric | Single-node | 3-node Raft cluster |
|---|---|---:|---:|
| 100 B   | p50   |  39.42 µs | 241.29 µs |
|         | p95   |  67.71 µs | 358.33 µs |
|         | p99   |  92.62 µs |   3.76 ms |
|         | p99.9 | 186.12 µs |  14.06 ms |
|         | max   | 375.17 µs |  81.52 ms |
| 1 KiB   | p50   |  46.46 µs | 256.96 µs |
|         | p95   |  94.29 µs | 451.67 µs |
|         | p99   | 158.25 µs |   2.21 ms |
|         | p99.9 | 310.21 µs |   4.41 ms |
|         | max   | 106.85 ms |   9.90 ms |
| 10 KiB  | p50   | 107.17 µs | 632.83 µs |
|         | p95   | 242.67 µs |   1.83 ms |
|         | p99   | 322.33 µs |   5.79 ms |
|         | p99.9 |   3.10 ms |  14.49 ms |
|         | max   |   4.82 ms |  52.76 ms |
| 100 KiB |  —    |  skipped — disk pressure this run |  — |

Pre-fix 10 KiB cluster percentile was **not available** (the test
failed mid-run with leadership loss). Post-fix p50 is 632 µs, p99.9
is 14.49 ms. This is the single sharpest acceptance signal.

## Interpretation

> **The interpretation below is historical** — it describes what the
> pre-fix snapshot found and why. The post-fix snapshot above is the
> resolved state after #233 and #236. Everything in this section is
> preserved because the engineering decisions downstream (and the
> review conversations in the PRs) referenced it.

**Cluster mode looks like per-record Raft apply, not per-batch.**
The sync publish steady-state (~23 ms/record) is the single clearest
reading: that is a quorum commit on APFS-backed storage with two
loopback follower RTTs — roughly `max(leader fsync, follower apply
RTT)` ≈ 15-25 ms per log entry on this hardware class.

What makes the result sharp is that **`PublishBatch(100 records)`
takes ~2.4 s per call — exactly 100 × the sync-single-record cost.**
A healthy "batch-the-wire, batch-the-Raft-apply" implementation
would land one Raft entry per RPC and measure ~24 ms per batch, not
~2,400 ms. So on today's implementation, record batching amortizes
the wire RPC but **does not amortize the Raft apply** — each record
in the batch becomes its own Raft log entry.

This is confirmed in the code path: `handleProduceBatch`
(`broker/internal/server/server.go:1375-1381`) loops over
`req.Records` and calls `s.core.Publish` once per record;
`publishClustered` (`broker/internal/broker/broker.go:388-414`)
then performs one `cluster.Apply` per `proto.Record`. There is no
`AppendBatchCommand` variant that bundles N records into a single
Raft log entry.

This is likely the dominant cause of the 141-24,000× ratios across
the three throughput scenarios: the SDK linger path and the explicit
batch path both save wire round trips but then pay the per-record
Raft cost regardless of batch size.

**Corollary: the ratio *narrows* as record size grows.** At 100 B
the cluster overhead is pure per-record Raft cost, so the ratio is
enormous; at 100 KiB the single-node side is already paying for the
bytes, so the fixed per-record Raft cost becomes a smaller
multiplier — 191× at 100 KiB sync, 215× at 100 KiB batched.

### Leadership loss under sustained load

The 10 KiB percentile size failed with
`broker: cluster apply: leadership lost while committing log`
52 seconds into the run, after the cluster had already sustained
~9 minutes of continuous ping-pong load (100 B and 1 KiB sizes
finished). 100 KiB then failed at `CreateTopic` because the cluster
was in a no-leader state.

This is a second real finding worth separating from the per-record
Raft-apply cost above: under the stock `hashicorp/raft` config (1 s
heartbeat / 1 s election timeout) and APFS-backed `raft-boltdb`
storage, **the leader can't hold leadership across a 10 K-publish
run at 10 KiB record size on this hardware.** The 1 s heartbeat has
to compete with each 23-28 ms apply for the FSM goroutine; if a
batch of apply work delays the heartbeat beyond 1 s, a follower
starts an election, the current leader steps down, and in-flight
publishes fail.

Fixes map cleanly:

- Batching N records into one Raft entry (the `Interpretation`
  section above) reduces apply frequency by N×, directly reducing
  the heartbeat-vs-apply contention.
- Increasing `HeartbeatTimeout` / `ElectionTimeout` from the 1 s
  default buys more slack before a slow apply forces an election —
  typical cluster-mode production configs run with 2-3 s timeouts.
- Moving `raft-boltdb` writes off the hot `Apply` path (write-behind
  via `NoSync` + periodic fsync, as a tunable) reduces per-apply
  latency, which in turn lets the heartbeat go out more often.

None of the three are speculative for this codebase — they are the
standard knobs for `hashicorp/raft`-based brokers at this stage.
Tracked in [#233](https://github.com/jedi-knights/holocron/issues/233)
(batched apply) and [#236](https://github.com/jedi-knights/holocron/issues/236)
(timeouts + fsync).

## What this means

The pre-fix snapshot answered "how much does durability-with-quorum
cost on Holocron today?" with two numbers: ~23 ms per record and
"leadership falls over under 9 minutes of sustained apply." The
post-fix snapshot answers the same question with **~250-650 µs per
record and zero leadership-loss events across the full run.**

That is the regime where a measured cross-system R=3 comparison
against NATS JetStream (with `Replicas: 3`) and Redpanda (RF=3)
becomes a fair fight. The remaining 7-10× cluster-vs-single-node
overhead is honest Raft commit + loopback RTT + follower apply
cost — the price of durability-with-quorum — not implementation
accident.

**Caveats, loudly**:

1. **One hardware target** (Apple M2 Ultra, macOS 25.6, APFS).
   Fsync latency and loopback RTT both differ on Linux bare metal;
   absolute numbers will narrow toward µs territory on NVMe +
   direct loopback. Ratio shape should hold.
2. **Single producer, single connection, single partition.** All
   throughput measured runs through one Raft group (one partition).
   Multi-partition cluster throughput — where each partition would
   be its own Raft group and could parallelize independently — is
   a separate follow-up.
3. **n2 (follower-dialed) vs leader-pinned.** The bench dials n2;
   n1 won election. Every publish adds one intra-process forward.
   The cost of that forward is small compared to the Raft commit,
   but a leader-pinned run would still be marginally faster.
4. **Cold data dirs, warm leader.** The script waits 5 s after
   cluster start for election. First-publish cold-start cost is
   not measured here.
5. **Post-fix fsync policy trades 100 ms of acked-but-unflushed
   log entries for per-apply throughput** (#236's default — Raft
   recovers them from quorum peers on clean crash). Strict-durability
   single-node deployments should set `LogStoreFsyncInterval: -1`
   to restore hashicorp's per-append fsync and pay the ~5× cost.

## Follow-ups

### Landed

1. **Batched Raft apply** —
   [#233](https://github.com/jedi-knights/holocron/issues/233),
   PR [#239](https://github.com/jedi-knights/holocron/pull/239).
   `AppendBatchCommand` carries N records in one Raft log entry.
   Batched-row ratios collapsed from 24,000× / 6,830× / 1,278× /
   215× to 4.9× / 4.3× / 4.3× / 10.4×.
2. **Raft tuning for sustained-load stability** —
   [#236](https://github.com/jedi-knights/holocron/issues/236),
   PR [#242](https://github.com/jedi-knights/holocron/pull/242).
   HeartbeatTimeout / ElectionTimeout raised 1 s → 2 s;
   MaxAppendEntries raised 64 → 256; `raft-boltdb` NoSync=true
   with 100 ms periodic fsync. Zero stepping-down events across
   the post-fix run, including the 10 KiB percentile that
   previously failed with `leadership lost while committing log`.

### Still open

3. **Linux bare-metal target** — removes the macOS APFS fsync
   latency on both sides. Absolute numbers should narrow toward
   lower-µs/lower-ms territory.
4. **Cross-system R=3 comparison** — NATS JetStream with
   `Replicas: 3` on the stream, Redpanda with RF=3, Holocron
   `--cluster`, same scenarios, same box. This is now viable
   with #233 + #236 landed; it's the measurement `vs-nats.md`'s
   follow-up list has been pointing at.
5. **Partition-count sweep under cluster mode** — does throughput
   scale linearly with partitions when every partition is a
   separate Raft group?
6. **Leader-pinned vs follower-forwarded** — isolate the cost of
   the forward hop by dialing the known leader vs a known follower.
7. **100 KiB percentile** — skipped in the post-fix run due to
   temp-disk pressure on the laptop. Not a load concern (1 KiB and
   10 KiB both pass) but worth filling in for completeness once a
   canonical bench target lands.

See the raw bench output under
[`reports/<timestamp>-single-vs-cluster/`](reports/) for the run that
produced the numbers above. Per-node Raft logs
(`cluster.n{1,2,3}.log`, `single.broker.log`) are produced on every
run but gitignored (`*.log`); re-run the script to regenerate them
locally — n1's log in particular shows the election + the
`failed to contact quorum of nodes, stepping down` moment that
corresponds to the 10 KiB percentile failure.
