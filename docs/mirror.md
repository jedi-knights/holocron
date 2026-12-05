# Mirror streams

Mirror streams replicate a topic across Holocron clusters. The classic
reasons: disaster recovery, geo-fanout, migrating workloads between
environments without downtime. Holocron's mirror ships as a pair of
Connect connectors — a Source that pulls from a remote cluster, and a
Sink that pushes to one. The broker stays dumb; replication is a
Connect concern, so a mirror is just another configured task on a
running worker.

## The model

```
  pull:                                   push:
  ┌──────────┐    mirror.Source         ┌──────────┐    mirror.Sink
  │ remote A │ ────────────────▶  B     │ local  A │ ────────────────▶  remote B
  │          │   (reads A,              │          │   (reads A,
  │          │    publishes B)          │          │    publishes B)
  └──────────┘                          └──────────┘
```

A Source lives on the destination side and pulls records in. A Sink
lives on the source side and pushes records out. Both report through
the local Connect worker's `Stats()`; the Source additionally exposes
per-partition `Lag()` against the remote's current high-water.

A **bidirectional mirror** is just one of each on either side with
distinct connector names, running side by side.

## Quickstart (CLI)

### Pull — mirror a remote topic into this cluster

```bash
holocronctl mirror start \
  --addr  local:9092  \
  --from  remote:9092 \
  --topic events
```

`--addr` is the broker the command talks to (local, destination).
`--from` is the remote (source) broker. Records flow remote → local.
`--target` (defaults to `--topic`) names the local destination topic
if you want to rename on arrival.

### Push — mirror a local topic to a remote cluster

```bash
holocronctl mirror push \
  --addr  local:9092  \
  --to    remote:9092 \
  --topic events
```

Symmetric: `--addr` is the local source broker, `--to` is the remote
destination. The push side uses a consumer group on the local broker
(default name `mirror-push-<topic>`) so multiple sink tasks share the
partition load.

### Bidirectional — two running processes

```bash
# Host A process 1 — publish A's events to B
holocronctl mirror push --addr A:9092 --to B:9092 --topic events

# Host A process 2 — pull B's audit log into A
holocronctl mirror start --addr A:9092 --from B:9092 --topic audit
```

Different topics on either side keeps semantics clean. For the same
topic replicating both ways, use distinct `--name` so the two
connectors have separate offset namespaces and consumer groups.

## Quickstart (Go)

### Pull

```go
tr, err := holocronnet.Dial("local:9092")
if err != nil { log.Fatal(err) }
defer tr.Close()

w, err := connect.NewWorker(tr)
if err != nil { log.Fatal(err) }

src := mirror.NewSource(mirror.SourceConfig{
    Name:        "mirror-events",
    Addr:        "remote:9092",
    SourceTopic: "events",
    // TargetTopic empty → publishes to "events" locally.
})
if err := w.AddSource(src, 8); err != nil { log.Fatal(err) }

ctx, cancel := context.WithCancel(context.Background())
defer cancel()
if err := w.Start(ctx); err != nil { log.Fatal(err) }

// ... let it run; w.Stop() for clean shutdown.
```

`maxTasks` (`8` above) caps task count; the Source returns one task
per remote partition unless capped. Each task owns one TCP connection
to the remote and Assigns its share of partitions.

### Push

```go
sink := mirror.NewSink(mirror.SinkConfig{
    Name:        "mirror-push-events",
    Addr:        "remote:9092",
    SourceTopic: "events",
    // Optional throughput knobs:
    Linger:      5 * time.Millisecond,
    MaxInFlight: 5,
})
if err := w.AddSink(sink, 4); err != nil { log.Fatal(err) }
```

Push-side tasks share a consumer group on the local broker. The
group coordinator assigns local partitions across them; each task
owns one Producer against the remote.

## Authentication

Mirror credentials pass straight through the SDK's handshake.
Configure the local and remote halves independently so the mirror can
cross tenant boundaries.

CLI:

```bash
# Different JWT for each side
holocronctl mirror start \
  --addr local:9092 \
  --credential-file ./local.jwt \
  --from remote:9092 \
  --from-credential-file ./remote.jwt \
  --topic events
```

If `--from-credential-file` (or `--to-credential-file` on push) is
unset, the local file is reused — the common same-tenant case.

Go:

```go
src := mirror.NewSource(mirror.SourceConfig{
    // ...
    Credential: sdk.JWTCredential(remoteJWT),
})
```

API-key auth uses `sdk.APIKeyCredential(key)` in the same slot.
JWT and API-key both ride the Credential field; the broker-side
verifier picks the right path based on `CredentialKind`.

## TLS

The CLI's `--tls-ca` / `--tls-cert` / `--tls-key` flags apply to
**both** local and remote dials in v1 — the assumption is same-cert
infra (one CA chain across all Holocron clusters). Per-side TLS flags
land when operators show up with mismatched trust stores.

Go API: pass `TLSConfig *tls.Config` on `SourceConfig` / `SinkConfig`.
Nil means plain TCP. The TLS config threads into `holocronnet.Dial`
on the remote; the local transport is dialed independently and can
use a different config if you're wiring it manually.

## Progress and lag

The CLI prints running stats every `--stats-interval` (default 10 s):

```
mirror mirror-events task=0 records=1420 bytes=1454080
mirror lag p=0 remote-hw=1450 last-off=1419 lag=30
mirror lag p=1 remote-hw=1380 last-off=1380 lag=0
```

- **records / bytes**: cumulative count the Connect worker's `Stats()`
  reports for this connector's tasks since they started.
- **lag** (pull only): `remote.HighWater - task.LastDeliveredOffset - 1`,
  clamped to `>= 0`. Source-side lag — how far the SourceTask has read.

Push-side progress adds publish-side counters per task:

```
mirror push task=0 published=1420 async-errors=0 pending=12
```

- **published**: records successfully handed to the remote producer
  (cumulative). Sourced from the Producer's `SendCount()`.
- **async-errors**: cumulative publish failures. These are replayed
  on the next Flush cycle; non-zero and growing means the remote is
  rejecting records (quota, auth, broker down).
- **pending**: records in the Producer's batcher waiting to flush to
  the remote.

Go API:

- `(*mirror.Source).Lag(ctx)` returns `[]LagReport{Partition, RemoteHW,
  LastOffset, Lag}`. One HighWater RPC per partition per call — safe
  on a timer, not on a hot loop.
- `(*mirror.Sink).Progress()` returns `[]SinkReport{TaskIndex,
  Published, AsyncErrors, Pending}`. Pure counter read — zero RPCs,
  safe to call frequently.

### Enumerating running mirrors

For push mirrors specifically — `mirror status` queries the local
broker for consumer groups whose names match the push-mirror
convention (default prefix `mirror-push-`) and prints per-partition
lag against each group's current committed offset:

```
$ holocronctl mirror status --addr local:9092
mirror mirror-push-events
  events/0  committed=1420  high-water=1450  lag=30
mirror mirror-push-audit
  audit/0   committed=812   high-water=812   lag=0
```

`--prefix` tunes the match if your push mirrors use a different
naming scheme (set via `--name` on `mirror push`); `--json` emits a
flat array of `{group, topic, partition, committed, high_water, lag}`
for scripting. A push mirror running with its default name shows up
automatically — nothing to register.

Pull mirrors have no equivalent local-broker trace to enumerate
from; they Assign remote partitions and publish into local topics,
both of which are indistinguishable from any other producer traffic
once the records land. Use the Source side's own
`--stats-interval` print or wire `Source.Lag` into your own
monitoring.

## Semantics and caveats

### At-least-once

The Connect worker commits the local offset (pull: source offset
store; push: local consumer group offset) **only after the batch is
durably acked on the destination**. If the destination errors, the
batch is replayed on the next cycle. Consumers downstream of a
mirror must be prepared for duplicate records.

### Ordering

- **Pull (Source)** preserves order per remote partition. Records
  within a partition arrive in offset order; cross-partition order is
  not preserved (same semantics as Holocron's own Consumer).
- **Push (Sink)** preserves order **per-record-key** on the remote
  via the `DefaultPartitioner` hash, but it does **not** preserve
  source-partition identity — the Connect `SinkTask` interface hands
  `[]proto.Record` to `Put` without the source partition. Operators
  needing strict source-partition = target-partition mapping should
  key records explicitly, or run a Source instead of a Sink (Source
  does preserve partition identity because each task Assigns a
  specific remote partition).

### Linger and MaxInFlight

Both ends of the mirror default to per-record sync publishing with
`MaxInFlight=1` — the order-preserving configuration. Setting
`Linger > 0` or `MaxInFlight > 1` on the Sink trades strict
per-partition order for throughput. See
[`bench/vs-redpanda.md`](bench/vs-redpanda.md) for the numbers these
knobs reach.

### Partition count mismatch

If the source topic has N partitions and the destination has M:
- Pull: records keep their source-partition offset metadata but
  publish via the destination's default partitioner, which hashes on
  key. Keyless records round-robin.
- Push: same story.

If you need the destinations to have matching partition counts, set
them up explicitly before starting the mirror — the connector doesn't
try to reconcile them.

## See also

- [`stage-6.md`](stage-6.md) — the Connect framework the mirror is
  built on. Covers Worker lifecycle, offset stores, source/sink task
  interfaces.
- [`auth.md`](auth.md) — JWT setup on the broker, operator keypair
  handling.
- [`authorization.md`](authorization.md) — scope grammar; a mirror
  operator typically needs `consume:<source-topic>` on one cluster
  and `produce:<target-topic>` on the other.
- [`bench/vs-redpanda.md`](bench/vs-redpanda.md) — the pipelining
  stack (wire v11 reqIDs + pipelined `conn.call` + batcher
  multi-in-flight + broker concurrent handlers) that lets a single
  mirror task saturate a cross-cluster link.
