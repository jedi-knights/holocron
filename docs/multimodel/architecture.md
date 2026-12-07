# Multi-model broker architecture — design record

**Status: Accepted 2026-12-06.** The architecture described below was approved and has shipped through milestone M4 (see [`roadmap.md`](roadmap.md) and the 12 **Accepted** ADRs under [`decisions/`](decisions/)). [`docs/architecture.md`](../architecture.md) remains the top-level architecture doc for the log tier; this document describes the tiered multi-model shape layered on top. Answers to the eight original approval-gating questions are in [`questions-answered.md`](questions-answered.md).

Companion documents under `docs/multimodel/`:
- [`spec-review.md`](spec-review.md) — Phase 1: what each spec contributes,
  organized by design concern.
- [`testing-strategy.md`](testing-strategy.md) — Phase 4: TDD + property +
  conformance + crash + simulation + benchmark.
- [`roadmap.md`](roadmap.md) — incremental milestones, each shippable as a
  developer tool.
- [`decisions/`](decisions/) — ADRs, all **Accepted 2026-12-06**.

---

## Phase 2 — current state

Holocron today is a **Kafka-shaped log broker** written in Go. It covers
only the log model from the three-model target. Current surface:

- **Modules** (Go workspace): `proto`, `sdk`, `broker`, `cli`, `connect`,
  `registry`, `streams`, `kv`, `object`, `examples`, `bench*`.
- **Broker primitive**: topic → partitions → segmented log + sparse index.
  Per-partition single-writer invariant.
- **Durability**: disk-backed segments with configurable fsync + atomic
  recovery + time/size retention. In-memory backend behind the same
  `Store` interface.
- **Clients**: `sdk.Producer` + `sdk.Consumer` (Go), plus
  `holocron-python` in a sibling repo. Linger + batching, max-in-flight
  pipelining, idempotent producer with broker-side dedup.
- **Wire**: binary length-prefixed framing (v11), reqID-demultiplexed
  pipelined RPCs over TCP, optional TLS + mTLS.
- **Clustering**: Raft via `hashicorp/raft`, leader election, follower
  redirect, mandatory mTLS between nodes.
- **Auth**: Ed25519-signed JWT credentials, scopes claim driving
  per-topic ACLs, denylist with SIGHUP reload.
- **Multi-tenancy**: account/namespace enforcement at every surface
  (topic visibility, name prefix, quotas, limits, retention bytes).
- **Observability**: Prometheus metrics (produce latency, fetch bytes,
  publish progress, mirror/sink progress).
- **Testing**: unit + integration under `-race`, per-package; wire
  fixtures for cross-language conformance; benchmark harness
  (`bench/`, `bench-nats/`, `bench-redpanda/`).

**Where current design fits the multi-model target**

- The broker-stays-dumb rule is the right default for all three models.
  Keep it.
- `Store` as a Strategy interface already abstracts memory vs disk
  durability. Extensible to new backends.
- The `broker/embed` + `broker/inproc` public façade supports library /
  embedded use — maps cleanly to the "developer tool" audience.
- Ed25519 JWT auth + mTLS is a credible production auth story. Keep.
- Observability surface and benchmark discipline are production-grade.

**Where current design conflicts with the multi-model target**

- **No queue semantics**: no per-message ack with redeliver + DLQ. The
  log consumer-group primitive is close but not the same — it tracks
  committed offsets, not per-message delivery state.
- **No ephemeral pub/sub**: every record hits the log, consumes disk,
  retains for at least `retention.ms`. MQTT-shaped QoS 0 fan-out does
  not fit — it should bypass the log entirely.
- **No topic wildcards**: subscribers address a specific
  `(topic, partition)` or consumer-group. MQTT `+` / `#` and NATS
  `*` / `>` are absent.
- **Single wire protocol**: native binary only. No MQTT, STOMP, AMQP.
- **Partition count is immutable post-create**: a strict property for
  log ordering, but pub/sub topics don't need partitions at all.
- **No session resumption for subscribers**: current consumer groups
  rebalance on disconnect; MQTT clean-session-false expects state to
  survive a disconnect without a rejoin.

None of these conflicts invalidates the existing code — they are
additions, not replacements. The log tier stays exactly where it is.

---

## Phase 3 — architecture proposal

### The central design question

> *What is the shared core that all three models sit on?*

Three options were evaluated. The recommendation is **Option C: tiered
with a shared routing/session/auth plane** (NATS JetStream-style
layering, adapted). The others are summarised here for completeness.

### Options compared

#### Option A — Durable log as the single primitive

Queues are "log + ack/redelivery state." Pub/sub is "log + ephemeral
consumers that don't persist offsets."

**Pros**
- Minimises conceptual inventory — one storage engine, one durability
  model, one replication story (which Holocron already has).
- Replayable queue is a genuinely attractive feature — "resend
  everything from yesterday."
- Already the Kafka-via-consumer-groups + Pulsar approach. Known to
  work.

**Cons**
- Ephemeral pub/sub pays log cost per message: every QoS 0 `publish`
  writes to disk, allocates a segment slot, consumes retention budget.
  For a 100-subscriber telemetry topic at 1 KHz, that's 360M
  records/hour on disk for ephemeral data. Cost structure is wrong.
- Per-message ack + redelivery needs **per-message state** (acked?
  delivery count? visible timeout?). Overlaying this on a log means
  either (a) a parallel ack-state log, or (b) rewriting records to
  mark state. Both are awkward.
- Retention semantics clash: a queue retains until ack; a log retains
  by time/size. Expressing queue retention in log terms requires
  retention = ∞ until acked, which disables the log's own retention
  for queue topics.

#### Option B — Three separate engines

One shared layer for auth + routing + wire + session; three engines
below it: `LogEngine`, `QueueEngine`, `PubSubEngine`.

**Pros**
- Each engine optimises for its own semantics. Pub/sub pays no disk
  cost; queue uses a work-queue data structure (not a log); log uses
  Holocron's existing segmented log.
- Clear bulkheading — pub/sub traffic can't DoS the log.
- Simpler per-engine code (no overlays).

**Cons**
- Three durability stories instead of one. Queue durability (per-message
  ack state) and log durability (per-partition commit log) have to be
  backed up / snapshotted / replicated separately.
- Three replication stories. Holocron's Raft covers the log; queue
  replication needs its own (per-queue Raft? primary-backup?). This
  triples the operational surface.
- Three retention stories. Three metrics shapes. Three recovery paths.
- Loses the "queue is a replayable log" win.

#### Option C — Tiered: durable log tier + ephemeral fast-path tier (**recommended**)

Two engines, not three:

1. **Durable tier** (= Holocron today, extended). Partitioned log with
   segmented storage + indexes + retention + Raft replication. Powers:
   - The **log model** directly.
   - The **queue model** via a "QueueConsumer" primitive that layers
     per-message ack state on top of the log, dead-letter via DLQ topic,
     visibility timeout, max delivery count. The log provides replay
     and durability; the QueueConsumer provides queue semantics.
2. **Ephemeral tier** = new. In-memory subject-tree router. Powers:
   - The **pub/sub model** (QoS 0 — the 99% case). Messages never touch
     disk. Routing is O(matching subscribers).
   - **Pub/sub QoS 1** opt-in by *promotion to the durable tier*: a
     QoS 1 subscription creates a hidden durable topic that the
     subscriber acks against. If/when the subscriber disconnects, the
     durable topic buffers until session expiry.

Both tiers share:
- **One topic namespace** (ADR-0004). A topic name can designate a
  durable topic, a queue (= durable topic + QueueConsumer policy), or
  a pub/sub subject. The disambiguation is at subscription time.
- **One auth + authorization plane**. Principal + ACL verbs are the
  same across tiers.
- **One wire protocol surface**. Native Holocron wire v12 (extended from
  v11) is the common entry; MQTT / STOMP / AMQP / HTTP adapt to it.
- **One observability plane**. OpenTelemetry + Prometheus; metric
  labels include a `tier` dimension.
- **One session + credit-flow abstraction**. Both tiers accept a
  `Session` + `Credit` from the ingress adapter.

**Why this wins**
- Clean cost structure: pub/sub pays pub/sub costs, log/queue pays log
  costs. No hidden write amplification.
- Minimal new engine complexity: only the ephemeral router is new;
  the queue layer is a thin per-message-state overlay on the log.
- Matches the dominant prior art: **JetStream + NATS core** is exactly
  this shape, which is why it is the sharp competitive frame.
  Holocron's advantage isn't the shape — it's that the durable tier has
  real per-partition ordering where NATS JetStream has publisher-side
  subject hashing (per `docs/comparison.md`).
- Each tier can evolve replication independently. Durable tier
  continues with Raft; ephemeral tier uses lightweight state
  gossip (if clustered) or stays single-node (if not).

### Recommended architecture — overview diagram

```mermaid
flowchart TB
    subgraph clients[Clients]
        C1[Native SDK<br/>Go, Python]
        C2[MQTT 5.0<br/>client]
        C3[STOMP 1.2<br/>client]
        C4[HTTP<br/>admin + data]
    end

    subgraph wire[Wire protocol adapters]
        W1[Native v12<br/>binary]
        W2[MQTT 5.0<br/>adapter]
        W3[STOMP 1.2<br/>adapter]
        W4[HTTP/WS<br/>adapter]
    end

    subgraph plane[Shared plane]
        AUTH[Auth + ACL<br/>JWT, SASL→Principal]
        ROUTE[Routing + topic namespace<br/>wildcards, bindings]
        SESS[Session + credit flow<br/>per-subscription state]
        OBS[Observability<br/>OTel, Prom, tracing]
    end

    subgraph tiers[Engines]
        DUR[Durable tier<br/>partitioned log<br/>+ queue overlay]
        EPH[Ephemeral tier<br/>in-memory router]
    end

    subgraph store[Storage]
        DISK[(Segment files<br/>+ sparse index)]
        MEM[(In-memory<br/>subject tree)]
    end

    C1 --> W1
    C2 --> W2
    C3 --> W3
    C4 --> W4

    W1 & W2 & W3 & W4 --> AUTH
    AUTH --> ROUTE
    ROUTE --> SESS
    SESS --> DUR
    SESS --> EPH

    DUR --> DISK
    EPH --> MEM

    DUR -.-> OBS
    EPH -.-> OBS
```

### Core abstractions and invariants

```mermaid
classDiagram
    class Message {
      +id: UUIDv7
      +timestamp: int64
      +headers: map[string]bytes
      +key: bytes
      +value: bytes
    }
    class Topic {
      +name: string
      +kind: enum{Log, Queue, PubSub}
      +partitionCount: int32  "Log/Queue only"
      +retention: Retention
    }
    class Partition {
      +topic: string
      +index: int32
      +headWater: int64
      +lowWater: int64
    }
    class Subscription {
      +topic: string
      +filter: string  "wildcards OK"
      +kind: enum{LogConsumer, QueueConsumer, PubSubSubscriber}
      +sessionId: string
    }
    class QueueDelivery {
      +messageOffset: int64
      +subscription: string
      +deliveryCount: int32
      +visibleAt: time
      +state: enum{Inflight, Acked, Nacked, Dead}
    }
    class ConsumerGroup {
      +groupId: string
      +topic: string
      +members: []Member
      +committedOffsets: map[int32, int64]
    }
    Topic "1" --> "*" Partition : contains
    Partition "1" --> "*" Message : stores
    Subscription --> Topic : addresses
    QueueDelivery --> Subscription : scoped to
    ConsumerGroup --> Topic : scoped to
```

**Invariants** (every ADR commits to keeping these):

1. **Per-partition single-writer** for every durable-tier topic. (Carried
   from existing `docs/architecture.md`.)
2. **One `Principal` type across all wire protocols.** Auth adapters
   resolve to it at handshake; the core sees only Principal + Account.
3. **No cross-tier writes from a single publish.** A publish lands in
   exactly one tier (durable or ephemeral). Promoting a subscription
   from QoS 0 to QoS 1 switches tiers; the durable copy is created
   from that point forward, not retroactively.
4. **Offsets are a durable-tier concept only.** Queues and logs use
   them; pub/sub does not.
5. **Subscription state outlives its connection.** Queue delivery state
   and pub/sub session state live broker-side keyed by durable identifier
   (queue name + consumer ID, session Client ID).

### Delivery guarantees per model

| Model | Default | Opt-in | Enforcement point |
|---|---|---|---|
| Log (`Append`) | At-least-once (retries → dup) | Effectively-once via idempotent producer (broker-side dedup) | Broker-side dedup table, keyed by `(producer-id, sequence-number)`. Already shipped. |
| Queue (`QueueConsume`) | At-least-once with ack | Dead-letter after N attempts; effectively-once via idempotent producer same as log | Broker-side `QueueDelivery` table + ack timer. Redelivery on timeout. DLQ via retention policy. |
| Pub/sub QoS 0 | At-most-once | n/a | None; best-effort fire-and-forget. Drop on slow-subscriber. |
| Pub/sub QoS 1 | At-least-once | n/a | Session-scoped durable buffer (promoted to durable tier on subscription attach). PUBACK gates delivery. |
| Pub/sub QoS 2 (wire-level only) | at-least-once internally | n/a | **Downgraded to QoS 1 semantics internally with best-effort dedup via `(session, message-id)`**. Documented. ADR-0002. |

### Ordering guarantees

| Scope | Guarantee |
|---|---|
| Within a partition (log/queue) | Strict order, broker-enforced single-writer. |
| Across partitions on the same topic | No guarantee — publisher's partitioning determines. |
| Within a pub/sub topic | Per-subscriber FIFO. |
| Across wildcard-matched topics | No guarantee — wildcard subscribers see interleaved order. ADR-0004. |
| Queue delivery first-attempt order | Preserved; nacks appear out-of-order. Documented as such. |
| Shared pub/sub subscription (MQTT `$share/...`) | No order across the share group. ADR-0004. |

### Storage engine

**Durable tier** inherits Holocron's existing segment format (see
`docs/data-model.md` + `docs/wire-v1.md`). Extensions for the multi-model
expansion:

- **Queue state storage**: a per-topic `QueueDelivery` table (CBOR-encoded,
  append-only, compacted). Keyed by `(topic, partition, offset,
  subscription)`. Stored alongside segments in a sibling `.queue` directory.
  This is the only new on-disk format.
- **Idempotent producer dedup table**: already exists.
- **Session state** (pub/sub): JSON lines in `sessions/<clientId>.json`,
  rewritten on subscribe/unsubscribe. Small — one row per subscribed
  topic filter. Expires at session-expiry.

**fsync policies** (per topic):

- `fsync=each`: every append fsyncs. Strongest durability, slowest.
- `fsync=batch`: fsync on segment boundary or N ms interval. Current
  default; good balance.
- `fsync=never`: ephemeral durable (same as memory backend but with the
  log semantics). For dev + tests.

**Retention**:

- **Log**: time + size, already implemented.
- **Queue**: until acked, plus optional max-age (for dead-letter).
  Compaction removes acked entries from the log in a background pass.
  ADR-0010.
- **Pub/sub**: not retained (ephemeral tier). QoS 1 session durable
  buffer retains until session expiry OR max size.

**In-memory backend behind the same interface**: `broker.NewMemory()`
and `embed.NewMemory()` already exist. Extended to the new primitives:
`QueueDelivery` and session state in in-memory maps.

### Flow control and backpressure

Mixed per tier:

- **Durable tier, log fetch**: pull-based with `MaxRecords` + `MaxWaitMs`
  (Holocron's current model). Unchanged.
- **Durable tier, queue consume**: **AMQP-style link credit**. Consumer
  issues `flow(credit=N)`; broker pushes up to N deliveries; each ack
  replenishes credit by 1. Backpressure via credit withhold.
- **Ephemeral tier, pub/sub**: **MQTT Receive Maximum** per session. For
  QoS 0, no flow control (drop on slow subscriber with observable
  slow-consumer event). For QoS 1, `receive-maximum` caps unacked
  inflight; publisher sees PUBACK rate as flow signal.

**Slow consumer handling** on ephemeral tier (ADR-0011):

- Default: **drop with slow-consumer event**. Count dropped messages;
  emit metric `pubsub_dropped_total` labeled by `(topic, session)`.
- Opt-in per-subscription: **promote to QoS 1 durable buffer** on
  slow-threshold breach. Trades memory for correctness.

### Wire protocols

Priority order (flagged for decision — see Questions below):

| Phase | Protocol | Scope | Rationale |
|---|---|---|---|
| Milestone 1 | Native v12 | All three models | Extend existing v11 with queue + pubsub opcodes. Fastest path to multi-model. |
| Milestone 2 | **MQTT 5.0** | Pub/sub primary, queue via shared-subs | Broadest IoT client ecosystem. Clean fit for ephemeral tier. |
| Milestone 3 | **STOMP 1.2** | Queue primary, pub/sub secondary | Trivially simple to implement; unblocks scripting-language clients. |
| Milestone 4 | **HTTP/REST + WebSocket** | Admin + browser clients | Admin REST already partially exists; add data-plane WS for browser pub/sub. |
| Later | AMQP 0-9-1 | Rabbit-compat | Only if demand materialises. Skip AMQP 1.0 entirely. |
| Never | Kafka wire | — | Explicit non-goal. Holocron's thesis is not wire-compat. |

### Auth design

- **Native auth**: Ed25519-signed JWT, scopes claim, denylist, SIGHUP
  reload. Already shipped. No change.
- **SASL adapter layer** for MQTT/AMQP/STOMP:
  - `PLAIN` resolves to `(username, password)` → broker-side lookup →
    Principal.
  - `SCRAM-SHA-256` for password auth without broker-side plaintext.
    Stored-key + salt per user.
  - `OAUTHBEARER` resolves via a configurable OAuth2 provider; claims
    map to Principal + scopes.
  - `EXTERNAL` via mTLS certificate CN → Principal.
- **Per-topic ACLs**: existing `holocron.scopes` claim, verbs expanded
  from `(produce, consume, admin)` to:
  - `produce`, `consume` (log + pub/sub read).
  - `queue:consume`, `queue:manage`.
  - `admin` (ACLs, topic lifecycle).
  See ADR-0009.

### Observability

- **Metrics**: OpenTelemetry semantic conventions for messaging. Labels:
  `(tier, topic, subscription, session)`.
- **Traces**: W3C traceparent + tracestate propagated through message
  headers on every tier. Record carries `header["traceparent"]`
  unchanged from publish to consume.
- **Logs**: structured, already shipped (`log/slog`).
- **Protocol errors on HTTP**: RFC 9457 Problem Details JSON shape.

### Developer-tool features

The "developer tool" audience (dev-local + CI) gets explicit first-class
support — per CLAUDE.md "capability-driven growth," this is not
decorative.

- **Zero-config launch**: `holocrond` with no flags starts an in-memory
  broker on localhost:9092, auth disabled, logs to stderr. Already
  possible; make it the explicit default behaviour for `holocrond` with
  no `--data-dir`.
- **Embedded/library mode**: `broker/embed.NewMemory()` returns a handle
  usable from tests. Already exists; extend to the queue + pub/sub
  primitives.
- **Inspector CLI**: `holocronctl` already has topic inspection;
  extend with:
  - `holocronctl queue list/inspect`
  - `holocronctl pubsub tree` (topic hierarchy view)
  - `holocronctl session list` (active pub/sub sessions)
  - `holocronctl peek <topic> [--offset N]` — read without committing
  - `holocronctl replay <topic> --from <offset> --to <offset>` — re-emit
    records via a transient consumer
- **Fault injection** (new): `--inject-faults` flag enables a middleware
  layer that can be configured via admin API to:
  - delay delivery by `d ms`
  - drop N% of deliveries
  - duplicate N% of deliveries
  - force redelivery on queue consume
  Expose via `holocronctl fault {delay|drop|dup|redeliver} <topic> <%>`.
  Fault config lives in-memory; wiped on restart. Documented as
  **dev-only — must not be enabled in production builds.**
- **TUI inspector**: `holocronctl tui` opens a Bubbletea interface
  showing topics/queues/sessions with live update. V3+.

### Production path

- **Config profiles**: `--profile=dev|prod`, where `dev` picks the
  in-memory/no-auth defaults and `prod` forces disk + TLS + auth.
  Default is `dev` for `holocrond` without a data-dir; `prod` when
  `--data-dir` is supplied.
- **Graceful shutdown**: existing ctx-cancel + wait-for-handlers pattern
  extends to queue ack timers + pub/sub session persist.
- **Upgrades**: wire version negotiation already exists (v11 handshake).
  v12 handshake adds queue + pub/sub opcode capability flags.
- **Clustering slot-in**: Raft replication stays log-only in v1 of the
  multi-model expansion. Queue state replication is a separate wave —
  design placeholders only.

### Explicit non-goals for v1

1. **Kafka wire protocol compatibility.**
2. **AMQP 1.0 support** (consider AMQP 0-9-1 later).
3. **Pub/sub clustering** — single-node ephemeral tier only.
4. **Queue replication** — queue state is per-node; failover is manual.
5. **Transactional producers across models.**
6. **Hierarchical broker federation** (leaf nodes, shovels).
7. **Compaction keyed on message content for queue/pubsub** — log-only.
8. **MQTT QoS 2 as an internal semantic** — wire-level accept with
   downgrade only.

---

## Questions for the user (block before implementation)

These decisions are yours to make. I will not guess them in code.

1. **Scope question — fundamental.** Is this a **pivot of Holocron**
   into a multi-model broker, or a **separate project living in this
   repo**? The three-model thesis conflicts with the current
   `docs/comparison.md` positioning ("Go-native, Kafka-shaped broker"
   as a NATS JetStream alternative). If pivot, the `README.md` +
   `docs/comparison.md` need a thesis rewrite. If separate project, the
   new work should go under a distinct module (e.g. `./mux/` or
   `./multi/`) and not touch the existing log broker's public API.

2. **Language confirmation.** Go 1.23+ is what I recommend given the
   existing codebase, Holocron's single-binary story, and the ecosystem
   for storage + Raft + TLS. Any reason to revisit? (Rust would
   trade ecosystem maturity for memory safety under concurrency; Zig
   is premature for production networking code.)

3. **Licensing.** Current repo is MIT. Multi-model brokers tread near
   Confluent-license + MongoDB-SSPL territory for their "Core" / "Cloud"
   split. Keep MIT? Switch to Apache 2.0 for better patent-grant story?
   This matters more at the multi-model scale than at log-only.

4. **Wire protocol priority order.** I recommended: native v12 →
   MQTT 5.0 → STOMP 1.2 → HTTP/WS → (AMQP 0-9-1 later, no AMQP 1.0, no
   Kafka wire). The MQTT-first choice optimises for IoT/mobile; the
   STOMP-first choice optimises for scripting-language access. Which
   audience is the first external one?

5. **ADR-0001 default disposition.** For the central "tiered vs. log-as-
   single-primitive" decision: do you want to go with the recommended
   Option C, or do you want me to write a counter-proposal for A or B
   first?

6. **Compatibility with existing clients.** Current `holocron-python`,
   `holocron-typescript`, `holocron-dotnet`, and Go SDKs talk wire v11
   (the frozen v1 contract). Multi-model expansion suggests wire v12.
   v11 clients must continue to work via version negotiation — the
   wire-v1 freeze means v12 can only add opcodes, never recycle v11
   byte values. Clean-slate v12-only is no longer on the table now
   that v1 is frozen.

7. **Who's the first production user?** The design above optimises for
   the "developer tool + credible production" dual audience. A specific
   use case (e.g. "replacing a RabbitMQ deployment at scale X" vs.
   "ingesting IoT fleet telemetry at scale Y") would let us weight
   milestone priorities.

8. **Deadline for Milestone 1.** The roadmap in `docs/roadmap.md` is
   paced in terms of "smallest useful slice" without calendar time.
   If there's an external constraint (conference talk, pilot
   deployment, funding milestone), that reshapes the slicing.

**Do not implement yet.** Approve the architecture (or request
revisions) before I touch production code.
