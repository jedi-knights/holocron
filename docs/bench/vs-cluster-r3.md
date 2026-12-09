# Holocron vs NATS JetStream vs Redpanda — 3-node R=3

The pairwise comparisons in [`vs-nats.md`](vs-nats.md) and
[`vs-redpanda.md`](vs-redpanda.md) run each broker in **single-node,
`replicas=1`** mode — the mode that stresses the broker's own hot
path. [`vs-cluster.md`](vs-cluster.md) measured Holocron against
itself in 3-node Raft mode, after #233 and #236 collapsed the
per-record apply and leadership-stability gaps.

**This page is the three-way, R=3 fight.** Same four scenarios, same
hardware, three systems each configured for a 3-node quorum replica
set:

- **Holocron** — native `./bin/holocrond --cluster` (3 processes)
- **NATS JetStream** — docker-compose, `Replicas: 3` on the stream
- **Redpanda** — docker-compose, `--replicas 3` on the topic

Each system runs to completion before the next starts. Nine broker
containers simultaneously on a laptop would produce numbers
dominated by resource contention, not architecture.

> **Status: SCAFFOLDING ONLY.** The compose files
> ([`docker-compose.bench-r3.yml`](../../docker-compose.bench-r3.yml)),
> bench extensions (`NATS_BENCH_REPLICAS`,
> `REDPANDA_BENCH_REPLICATION_FACTOR` env-var hatches), and
> orchestration script
> ([`scripts/bench-cross-system-r3.sh`](../../scripts/bench-cross-system-r3.sh))
> are in. **No run has been taken yet** — the laptop target is wrong
> for canonical cross-system numbers; see the "Why not run this on
> the laptop today" note under [What's next](#whats-next).

## Setup

### Holocron cluster

Same native 3-process configuration used in `vs-cluster.md`'s
post-fix snapshot. Wire ports `127.0.0.1:19091` / `19092` / `19093`,
Raft on `19191` / `19192` / `19193`. Bench client dials `:19092`.

### NATS JetStream R=3

```
docker compose -f docker-compose.bench-r3.yml --profile nats-r3 up -d
```

Three `nats:2.10` containers (`bench-nats-1,2,3`) sharing cluster
name `bench`, routed on port `6222`. Only `nats-1` publishes port
`4222` to the host. Stream `bench` is created with `Replicas: 3`
via `NATS_BENCH_REPLICAS=3` on `jetstream.StreamConfig`.

### Redpanda RF=3

```
docker compose -f docker-compose.bench-r3.yml --profile redpanda-r3 up -d
```

Three `redpandadata/redpanda:v24.2.1` containers
(`bench-rp-1,2,3`) in `--mode=dev-container` with seeds pointing at
each other. Only `rp-1` publishes port `9092` to the host. Topic
`bench` is created with `ReplicationFactor: 3` via
`REDPANDA_BENCH_REPLICATION_FACTOR=3`.

## Scenarios

Same shared subset `vs-nats.md` and `vs-redpanda.md` use. Record
sizes: 100 B, 1 KiB, 10 KiB, 100 KiB. 100 KiB percentile size
skipped by default (disk pressure on the laptop target; keep the
other three which are the critical ones).

| Scenario | What it measures |
|---|---|
| `BenchmarkProduce_Network*` | Synchronous single-record publish — one connection, one call, blocks until durably acked |
| `BenchmarkProduceBatch_Network*` / `ProduceAsync_Network_NATS` | Pipelined / batched throughput ceiling per connection |
| `BenchmarkProduceLinger_Network` (Holocron only) | Ergonomic SDK linger-and-batch path |
| `TestLatency_Produce_Network*` | 1 K-warmup + 10 K-measured percentile ping-pong at 100 B / 1 KiB / 10 KiB |

## Snapshot

_Not run yet — see "Why not run this on the laptop today"._

### Synchronous single-record publish

| Record size | Holocron R=3 | NATS JetStream R=3 | Redpanda RF=3 |
|---|---:|---:|---:|
| 100 B   | TBD | TBD | TBD |
| 1 KiB   | TBD | TBD | TBD |
| 10 KiB  | TBD | TBD | TBD |
| 100 KiB | TBD | TBD | TBD |

### Pipelined / batched publish

| Record size | Holocron (`PublishBatch` 100/RPC) | NATS (`PublishAsync`) | Redpanda (`Produce` + linger 5 ms) |
|---|---:|---:|---:|
| 100 B   | TBD | TBD | TBD |
| 1 KiB   | TBD | TBD | TBD |
| 10 KiB  | TBD | TBD | TBD |
| 100 KiB | TBD | TBD | TBD |

### Percentile latency — synchronous publish

| Size | Metric | Holocron | NATS | Redpanda |
|---|---|---:|---:|---:|
| 100 B | p50 | TBD | TBD | TBD |
|       | p99 | TBD | TBD | TBD |
|       | p99.9 | TBD | TBD | TBD |
| 1 KiB | p50 | TBD | TBD | TBD |
|       | p99 | TBD | TBD | TBD |
|       | p99.9 | TBD | TBD | TBD |
| 10 KiB | p50 | TBD | TBD | TBD |
|        | p99 | TBD | TBD | TBD |
|        | p99.9 | TBD | TBD | TBD |

## What's next

### Why not run this on the laptop today

Three reasons, same order of priority they're documented elsewhere:

1. **Containerization bias.** Holocron runs native macOS/arm64;
   NATS and Redpanda run in Docker Desktop's Linux VM. The
   ~10-30 µs VM hop that `vs-nats.md` and `vs-redpanda.md` flag as
   a caveat is still present. A canonical cross-system number
   needs everyone on the same substrate — native Linux on bare
   metal is the clean answer.
2. **Disk pressure.** The `vs-cluster.md` run already filled the
   laptop's temp disk at the 100 KiB percentile size. Adding two
   more disk-backed broker clusters makes this worse, not better.
3. **CPU / IO contention.** Even running one system at a time,
   three brokers on one laptop fight each other's fsync paths
   through the same APFS SSD. The numbers would still be
   workstation-snapshot grade; shipping them as the headline
   comparison between three Go-native brokers would set the wrong
   reference point.

### How to run this when a canonical target lands

On a Linux bare-metal or dedicated-VM host with Docker installed:

```
./scripts/bench-cross-system-r3.sh
# → docs/bench/reports/<timestamp>-cross-system-r3/
#     ├─ holocron.txt
#     ├─ nats.txt
#     └─ redpanda.txt
```

Expected wall time: minutes for image builds + ~10 min per system
(three systems sequentially) + the percentile harness. All-in
~45-60 min for the subset above; add ~20 min per profile for the
full 4-size percentile sweep if disk allows.

### Follow-ups once the snapshot lands

1. Publish numbers in the Snapshot section above; drop the
   "SCAFFOLDING ONLY" banner.
2. Interpretation section covering the three-way shape — not just
   who's fastest, but where each system's architectural choices
   show up (e.g. NATS's subject-based routing overhead, Redpanda's
   Kafka wire-protocol handling, Holocron's single-cluster-wide
   Raft group).
3. Pairwise percentile comparisons that update the ratio tables
   in `vs-nats.md` and `vs-redpanda.md` with R=3-vs-R=3 numbers
   alongside the current R=1 ones.
4. Partition-count sweep (does each system scale linearly as
   partitions get their own Raft/JetStream/Kafka-ISR groups?).
5. Multi-producer throughput ceiling per system.

## See also

- [`vs-nats.md`](vs-nats.md) — pairwise Holocron-vs-NATS at R=1.
- [`vs-redpanda.md`](vs-redpanda.md) — pairwise Holocron-vs-Redpanda at R=1.
- [`vs-cluster.md`](vs-cluster.md) — Holocron single-node vs Holocron 3-node Raft (pre- and post-fix).
- [`docker-compose.bench-r3.yml`](../../docker-compose.bench-r3.yml) — the two R=3 cluster profiles this doc depends on.
- [`scripts/bench-cross-system-r3.sh`](../../scripts/bench-cross-system-r3.sh) — the orchestration this doc's Snapshot section will quote once run.
