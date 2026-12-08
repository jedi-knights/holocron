# Jepsen-style fault injection

This directory holds Holocron's fault-injection test suite and the
reports it produces. The goal is to back the project's core thesis
— *real per-partition ordering across any nemesis sequence* — with
our own evidence, not a comparison to JetStream's third-party
Jepsen result.

## What we test

**Invariant:** for every (topic, partition), the sequence of records
observed at any node after a fault sequence satisfies:

1. **Contiguous offsets starting at 0** — no gaps, no duplicates.
2. **Per-partition write order preserved** — if the leader acked
   record `k_i` before `k_j`, every surviving node orders them the
   same way.
3. **Durability of acked writes** — a record whose `Apply` returned
   nil from the leader is present on at least a quorum of nodes
   after the nemesis window closes.

We do **not** test:

- Cross-partition ordering (never claimed).
- Liveness under majority failure (quorum loss is expected to stall).
- Client-side retry semantics (covered by the idempotent-producer
  tests elsewhere).

## Approach

The first wave of tests lives in-tree as Go tests under
[`broker/internal/cluster/`](../../broker/internal/cluster/),
using the existing `startCluster(t, 3)` harness for crash nemeses
and `startClusterWithProxies(t, 3)` for reversible network-level
nemeses. Both harnesses boot a real `hashicorp/raft` cluster on
loopback TCP with real replication and real leader election.
Crash nemeses manipulate the cluster through the public surface
(`cluster.Close()`). Network nemeses interpose a per-node TCP proxy
between peers and the raft listener; the test blocks and unblocks
the proxy to simulate a reversible partition without touching OS
network state.

**Why not Clojure Jepsen framework?** Jepsen (the framework) adds a
Clojure dependency and a VM-orchestration layer that would
significantly expand this repo's build surface. The in-tree Go
harness catches the same category of bugs — ordering violations
under partition/crash — at a fraction of the maintenance cost. If
and when we hit a correctness question only the full framework can
answer (e.g., a workload that genuinely needs linearizability
checking via `elle`), we add a sibling repo `holocron-jepsen` with
the Clojure harness. Until then, in-tree Go runs in every CI build
and never falls out of sync with the broker code.

**"Jepsen-grade" means rigor, not toolchain.** What makes a Jepsen
result credible is (a) a real distributed deployment, (b) a real
fault model, (c) a strong invariant checker, and (d) a reproducible
report. The in-tree harness provides all four.

## Reports

Each test run emits a structured report to
[`reports/`](reports/) (added as tests land). The report format is
one Markdown file per nemesis class:

```
docs/jepsen/reports/
  leader-crash.md          # process-level crash nemesis
  network-partition.md     # (TBD) partition nemesis
  clock-skew.md            # (TBD) clock skew nemesis
```

Each report includes:

- **Nemesis description** — what's injected, when, for how long.
- **Workload description** — producer concurrency, record shape,
  partition count, total record count.
- **Invariant checks** — what we assert post-nemesis.
- **Last run** — date, git SHA, pass/fail summary.

## Roadmap

| Nemesis | PR | Status |
|---|---|---|
| Leader crash (`cluster.Close()`) | #209 | shipped |
| Follower crash (single-node loss, no election) | #210 | shipped |
| Network partition (minority, reversible) | #211 | shipped |
| Repeated partition (oscillating fault) | this PR | in flight |
| Clock skew | TBD | planned — needs raft clock-injection seam |
| Disk-full / slow-disk | TBD | planned — needs disk-backed harness |
| Rolling restart across all nodes | TBD | planned — needs disk-backed harness |
| Majority partition (2 of 3 isolated) | TBD | planned — needs bidirectional isolation; current asymmetric proxy insufficient |

## Running

```bash
make jepsen            # run every Jepsen test with -race
go test -race -count=1 -run TestJepsen ./broker/internal/cluster/...
```

A pass takes roughly 30 s per nemesis (dominated by Raft leader-
election and replication settle times). Suite is suitable for
every CI run — not gated to a separate workflow.
