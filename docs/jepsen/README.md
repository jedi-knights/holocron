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
using one of five harnesses, each suited to a class of nemesis:

- `startCluster(t, 3)` — plain 3-node raft cluster for crash
  nemeses. Nemesis = `cluster.Close()`. In-memory storage; state
  does not survive restart.
- `startClusterWithProxies(t, 3)` — per-node TCP proxy in front of
  each raft listener, for minority-partition nemeses. Asymmetric:
  blocks peer→node inbound only.
- `startClusterWithStreamLayers(t, 3)` — injects a custom
  `raft.StreamLayer` via the `cluster.Config.StreamLayer` seam so
  Accept AND Dial both run through controllable glue. Bidirectional
  isolation, needed for majority-partition nemeses.
- `startDiskCluster(t, 3)` — disk-backed `storage.FileStore` per
  node so records survive a close/reopen cycle. Required for
  rolling-restart nemeses; tests must stamp offsets so the FSM's
  Stage 9 dedup guard fires on replay (OffsetUnstamped would
  duplicate records).
- `startClusterWithStores(t, stores)` — caller-supplied stores,
  used to inject `faultStore` wrappers for the disk-fault nemesis.

All five harnesses boot a real `hashicorp/raft` cluster on loopback
TCP with real replication and real leader election.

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
| Repeated partition (oscillating fault) | #212 | shipped |
| Majority partition (2 of 3 isolated, bidirectional) | #213 | shipped |
| Rolling follower restart (disk-backed, state survives) | #214 | shipped |
| Disk-full / slow-disk (follower fault, cluster stall tolerance) | this PR | in flight |
| Clock skew | TBD | planned — needs raft clock-injection seam (likely out-of-reach without upstream changes) |

**FSM apply-error visibility — step 1 of repair, shipped:** the
FSM's `applyAppend` used to silently drop storage errors, leaving
follower-side gaps that no operator could detect. The FSM now bumps
`holocron_fsm_apply_errors_total{reason=...}` on every apply
failure, exposed via Prometheus and alerted on by
`HolocronFSMApplyErrors` (severity: critical). The disk-fault
Jepsen test now asserts that counter advances on the
fault-injected node — the condition is observable, not silent.
**Repair itself is still future work:** the counter surfaces the
divergence but no automatic mechanism closes the gap (operator
recourse is drain + replace the node). A Stage-9-style periodic
catch-up for divergent followers is the natural follow-on.

## Running

```bash
make jepsen            # run every Jepsen test with -race
go test -race -count=1 -run TestJepsen ./broker/internal/cluster/...
```

A pass takes roughly 30 s per nemesis (dominated by Raft leader-
election and replication settle times). Suite is suitable for
every CI run — not gated to a separate workflow.
