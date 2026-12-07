# Spec review — multi-model broker

**Status: Accepted 2026-12-06 — reference material for the shipped M1–M4 surface.** This was the spec-research phase of the original design task; the adoption decisions it fed are now **Accepted** in [`decisions/`](decisions/), and the queue + pub/sub + MQTT surfaces that drew from it have shipped. Kept as reference for the specs each decision was weighed against. The question this document answers:
*for each design concern a broker has to solve, what does each spec say,
which semantics are worth adopting in Holocron's multi-model expansion,
and which are worth avoiding?*

Organized by concern, not by spec. Every spec appears under multiple
concerns; the point is to compare approaches on each axis.

Scope: adopt or reject for Holocron's three target models
— **queue** (RabbitMQ/AMQP-shaped), **log** (Kafka-shaped,
Holocron's current primitive), and **lightweight pub/sub**
(MQTT/NATS-shaped).

---

## 1. Delivery guarantees

### What each spec defines

**MQTT 5.0** (OASIS, Section 4.3) defines three QoS levels on a per-publish
basis — negotiated down to the minimum of publisher QoS and subscriber-granted
QoS.

- **QoS 0** (at-most-once, Section 4.3.1): fire-and-forget. No PUBACK.
- **QoS 1** (at-least-once, Section 4.3.2): PUBACK from receiver; publisher
  resends until acked. Duplicate possible.
- **QoS 2** (exactly-once, Section 4.3.3): four-way handshake —
  PUBLISH → PUBREC → PUBREL → PUBCOMP. Guarantees exactly-once *delivery
  to a single receiver within the session*.

**AMQP 1.0** (OASIS, Section 2.6.12, delivery states): source and target
settle deliveries independently. Three outcomes on the receiver side —
*accepted*, *rejected*, *released* — plus *modified* (Section 3.4.5).
The settlement mode (`sender-settle-mode`, `receiver-settle-mode`)
determines whether settlement is required:

- **settled** = fire-and-forget (AMQP's at-most-once).
- **unsettled on sender, settled-on-receipt on receiver** = at-least-once.
- **unsettled on both** = AMQP's shape for exactly-once, achieved via the
  broker storing the delivery state until both ends settle.

**Kafka** (protocol docs + KIP-98 idempotent producer + KIP-98 transactions):

- Default producer = at-least-once (retries → duplicates possible).
- **Idempotent producer** (KIP-98) deduplicates on the broker by
  `(producer-id, sequence-number)` — eliminates retry-induced duplicates
  for a single producer session.
- **Transactional producer** (KIP-98 part 2) adds cross-partition atomic
  writes and `read_committed` consumer isolation for effectively-once.
- Consumer semantics are offset-controlled by the app.

**NATS core** = at-most-once. **JetStream** = at-least-once with ack
(`AckExplicit`), effectively-once with message-ID dedup + transactional
publish.

**CoAP PubSub** (draft-ietf-core-coap-pubsub-22, Section 1.2): explicit
*best-effort with eventual consistency*. The spec is honest: "a message
may be silently coalesced when a newer message on the same topic is
delivered… or be delivered twice." This is **not** a guarantee —
it is a documented non-guarantee.

**MoQT** (draft-ietf-moq-transport-23, Section 11.2): datagram-delivered
objects face inherent QUIC datagram loss; subgroup-streamed objects
inherit QUIC stream reliability. Publisher-set priority affects
transmission order under congestion.

**Web Push RFC 8030** (Section 5.2): push server stores messages up to
their TTL; delivers best-effort. `Urgency` header hints scheduling;
`Topic` enables replace-by-topic (newer message supersedes older with
the same Topic header). Not a delivery guarantee — a *replacement*
guarantee.

### What Holocron should adopt

| Model | Required guarantees | Where enforced |
|---|---|---|
| Log (current) | At-least-once by default; effectively-once via idempotent producer (already shipped). | Producer SDK + broker-side dedup table. |
| Queue (new) | At-least-once with per-delivery ack, redeliver on nack/timeout, dead-letter after N attempts. Effectively-once via idempotent producer same as log. | Broker-side delivery state + ack timer. |
| Pub/sub (new) | At-most-once default (QoS 0 shape). Opt-in QoS 1 via per-subscription durable receipt. **Skip QoS 2** — see "models in conflict" below. | Subscription state (ephemeral or durable). |

### What to avoid

- **MQTT QoS 2's four-way handshake.** It is universally criticized as
  low-value for its complexity; most MQTT deployments pin QoS 1 and
  use application-level idempotency. Supporting QoS 2 on the wire is
  cheap as a compatibility move once we speak MQTT; implementing it
  as an internal semantic across queue/log is not worth the storage
  cost. Document QoS 2 as "accepted on the MQTT ingress wire, downgraded
  to QoS 1 semantics internally with best-effort dedup."
- **AMQP `modified` outcome** (Section 3.4.5) — redundant with `released`
  + delivery-count tracking. Adopt `accepted`/`rejected`/`released` only.
- **Kafka's full transactional-producer complexity.** The idempotent-producer
  subset Holocron already has is what 95% of users use; cross-partition
  transactions add a coordinator state machine that constrains the
  design elsewhere. Defer.

### Models in conflict

**Queue redelivery vs. log ordering.** A queue's redelivery-on-nack
semantic breaks per-partition ordering: redelivered message N arrives
after N+1 was already delivered. The conflict is genuine and must be
called out:

- **Log**: strict per-partition order; no redelivery. A failed consumer
  reads from the next offset forward; nothing goes back.
- **Queue**: redelivery is the whole point. Order of first-attempt
  delivery is partially preserved, but nacks shuffle.

Resolution: offer them as **distinct subscription types** on the
same underlying log, not as a unified abstraction. See ADR-0003.

---

## 2. Ordering guarantees and their scope

### What each spec defines

**Kafka**: strict per-partition ordering. Ordering across partitions
is undefined. Enforced by the broker (not by publisher-side hashing).

**AMQP 1.0** (Section 2.6.6): link-level ordering within a single link
from sender to receiver. No ordering between links on the same session.
A queue preserves enqueue order, but competing consumers may process
out of order.

**MQTT 5.0** (Section 4.6): ordering is per-client, per-topic, per-QoS.
A client sending to one topic with QoS 1 observes receipt order on any
single subscriber with matching QoS. Shared subscriptions (Section
3.8.3.1) explicitly drop order across the share group.

**NATS core**: subject-order best-effort; no guarantee across subject
hierarchies. **JetStream** stream order within a stream is Raft-committed,
but the Jepsen 2.12.1 analysis cited in Holocron's own
`docs/comparison.md` documents a case where ordering breaks under
truncation — this is the sharp competitive opening Holocron's current
thesis exploits.

**MoQT** (Section 2.2): subgroups preserve object-ID ordering on a QUIC
stream. Across subgroups, ordering is explicit via delivery mode choice.

**CoAP PubSub**: no ordering guarantee at all — "may be silently coalesced."

### What Holocron should adopt

**Preserve per-partition ordering as a broker primitive** across all three
models. This is already the differentiator against NATS JetStream
(Holocron's `docs/architecture.md` "broker stays dumb" rule enforces
single-writer per partition). The expansion:

- **Log model**: unchanged — per-partition ordering.
- **Queue model**: enqueue order preserved on first delivery attempt;
  per-consumer order preserved for messages delivered to that consumer.
  Nacks surface as explicit "out of order" events, not silent reordering.
- **Pub/sub model**: per-topic ordering per-subscriber. Shared subscriptions
  (MQTT 3.8.3.1 style) are opt-in and documented as dropping order.

### Models in conflict

**Pub/sub wildcards and partitioning.** MQTT topic filters (Section 4.7)
use `+` single-level and `#` multi-level wildcards; NATS uses `*` and `>`.
Subscribers may subscribe to `orders/*/paid`. With N partitions per topic,
the broker must either (a) order within each `orders.us.paid`, `orders.eu.paid`
independently and accept that the wildcard subscriber sees interleaved
order, or (b) consolidate through a single routing queue that reorders.

Resolution: option (a). Wildcard subscriptions are documented as "no
ordering guarantee across matching topics; only within each matching
topic." Matches MQTT + NATS semantics. See ADR-0004.

---

## 3. Flow control and backpressure

### What each spec defines

**AMQP 1.0 link credit** (Section 2.6.7, 3.4.1) is the gold standard. The
receiver issues `flow` frames granting N credit; the sender may transfer
up to N. Each transfer consumes one credit. The receiver replenishes
by issuing more flow frames. This is a hop-by-hop windowed flow control:

- No pulling required by the receiver — publish is push, but credit-gated.
- Natural batching — the sender fills the window.
- The receiver drains at its own pace; backpressure propagates implicitly.

**MQTT 5.0** (Section 3.2.2.3.3, Receive Maximum): the client sets a cap
on unacked inflight PUBLISH QoS > 0 messages. Simpler than AMQP credit
— a single integer per session.

**Kafka**: no explicit flow control on produce. The broker exerts
backpressure by stalling the TCP write path when the replication/write
pipeline falls behind. On consume, Kafka is pull-based: the consumer
asks for records, bounded by `max.poll.records` + `fetch.max.bytes`.
The pull model *is* the flow control.

**NATS core**: subscriber-side slow-consumer disconnect — if a subscriber
can't keep up, the server drops messages or disconnects it. Not flow
control; it's overflow handling.

**JetStream** push consumers: `MaxAckPending` caps unacked deliveries
per consumer — a Kafka-shaped flow ceiling.

**CoAP PubSub**: 4.29 "Too Many Requests" with `Max-Age` rate hint
(Section 3.4). Publisher-side rate limiting, server-controlled.

**MoQT**: inherits QUIC stream flow control (RFC 9000 Section 4) —
per-stream byte windows, connection-level windowed flow control.

**Web Push RFC 8030** (Section 5): urgency + topic are the only flow
control knobs — no credit model.

### What Holocron should adopt

- **Log fetch (current Holocron)**: pull-based with `MaxRecords` +
  `MaxWaitMs`. Already correct — matches Kafka's `fetch.max.bytes` +
  `fetch.max.wait.ms`. No change.
- **Queue delivery**: adopt **AMQP link credit** as the model. Consumer
  issues N credit, broker pushes up to N messages, consumer acks or
  nacks each, credit replenishes on ack. Backpressure via credit
  withhold. This is the right pattern for "competing consumers" — it
  naturally spreads delivery proportionally to credit each consumer
  grants.
- **Pub/sub delivery**: adopt **MQTT Receive Maximum** as the per-session
  cap. For QoS 0, no flow control (it's fire-and-forget); for QoS 1, a
  single integer `max_inflight` per session. Simpler than credit; matches
  MQTT's wire model if we ever speak MQTT.

### What to avoid

- **Kafka-style silent TCP backpressure for queue/pubsub.** It works for
  log because consumers pull. For queue/pubsub (push semantics),
  TCP-only backpressure is too coarse — a single slow consumer degrades
  all subscribers on the same conn. Use credit / receive-maximum
  instead.
- **NATS "disconnect slow consumer" model.** Reasonable for
  truly-ephemeral pub/sub, but surprising for applications. Prefer
  credit withholding + explicit slow-consumer events the operator
  can observe.

---

## 4. Sessions and state

### What each spec defines

**MQTT 5.0** (Section 3.1.2.11.2, Session Expiry Interval): sessions survive
disconnect up to a client-declared interval. On reconnect with same
Client ID, the session (subscriptions, unacked QoS > 0 messages) resumes.
`Session Expiry Interval = 0` means "clean session on disconnect";
`0xFFFFFFFF` means "never expire."

**AMQP 1.0** (Section 2.6.1): sessions multiplex multiple links on one
connection. Session state includes per-link delivery-ID counters;
resume semantics via `incomplete-unsettled` on link attach.

**Kafka consumer groups** (KIP-62 session timeout, KIP-429 incremental
cooperative rebalance): session timeout, heartbeat interval, rebalance
on member join/leave. State lives broker-side (committed offsets).

**NATS JetStream durable consumers**: the consumer is a broker-side
object with its own ack/nack state, delivery-count tracking,
redeliver policy. Survives client reconnect.

**CoAP PubSub**: relies on RFC 7641 Observe — a per-request observation
relationship. "Keepalive" is `observer-check` property bounding max
seconds between confirmations (Section 2.2.1).

**MoQT**: subscriptions are stateful (§3.1, Idle → Pending → Established
→ Terminated), carry Location Filter + Range Filter, support pause/resume.

### What Holocron should adopt

**Core principle: all persistent subscription state lives broker-side.**
This is already how Holocron does consumer groups (committed offsets +
generation); extend the pattern:

- **Log consumers**: already correct. `Subscribe` + committed offsets.
- **Queue consumers**: broker-side state = delivery table (which messages
  have been delivered to which consumer, with ack timers + redelivery
  counts). Client just presents a credential; broker owns the state.
- **Pub/sub sessions**: broker-side session table keyed by Client ID.
  Carries subscription list + session expiry. On reconnect, broker
  recognises Client ID and resumes. Matches MQTT 5.0 Section 3.1.2.11.

**Session expiry**: adopt MQTT's model — client declares expiry on
connect, broker expires session after that many seconds offline.
Default to 5 minutes (balance between reconnect-friendliness and
state footprint).

### What to avoid

- **Client-managed subscription state** (what CoAP PubSub does for its
  Observe observations). Fine for small-device protocols; bad for a
  broker whose job is to be the source of truth.
- **AMQP's `incomplete-unsettled` resumption dance** (Section 2.6.2).
  Elegant but adds complexity we don't need if ack state lives
  broker-side anyway.

### Models in conflict

**Session expiry vs. log retention.** A pub/sub session with 24h expiry
and a queue with 7d retention live very different time horizons. A log
topic does not expire its records just because no consumer has read
them. Resolution: sessions, queues, and logs each have their own
retention knob — don't try to unify. See ADR-0005.

---

## 5. Routing and addressing

### What each spec defines

**AMQP 0-9-1** (Section 1.1): exchanges + bindings + queues. Exchange
types: `direct` (exact routing-key match), `topic` (wildcard routing-key),
`fanout` (ignore key, deliver to all bound queues), `headers` (match on
message properties). Routing is a broker-side computation per publish.

**AMQP 1.0**: no exchange concept. Routing is "target node address" on
the link attach. The broker interprets the address.

**MQTT 5.0** (Section 4.7): topic filters with `/` separator, `+` single-level
wildcard, `#` multi-level wildcard. `$`-prefixed topics are reserved for
broker-internal (e.g. `$SYS/`). Shared subscriptions (Section 3.8.3.1):
`$share/{group}/{filter}` distributes messages across subscribers in the
share group.

**NATS**: subject hierarchy with `.` separator, `*` single-level, `>`
multi-level. Queue groups distribute messages across consumers in the
group — similar to MQTT shared subscriptions, syntactically different.

**Kafka**: topic + partition only. No routing — partition selection is
publisher-side (round-robin, key-hash, or custom).

**CoAP PubSub**: topics are REST resources; discovery via
`/.well-known/core`. No wildcards in subscription — clients subscribe to
specific topic-data URIs they discovered (Section 2.3, 2.4).

**MoQT**: hierarchical track namespace (up to 32 fields) + track name.
Namespace-prefix matching (§2.4.2) for discovery. No wildcards within
subscriptions; explicit per-track.

**CloudEvents v1.0**: `subject` attribute enables "simple string-suffix
filter" without inspecting payload. Supplements but doesn't replace
protocol-level routing.

### What Holocron should adopt

- **Log**: keep Holocron's current `topic + partition` model; no routing.
  Publisher chooses partition by key (DefaultPartitioner) or explicit index.
- **Queue**: adopt a **simplified AMQP 0-9-1 exchange model**:
  - `direct` exchange with exact routing-key match (= the default case).
  - `topic` exchange with wildcard routing-key matching (reuse MQTT-style
    `+` / `#` wildcards to stay consistent with the pub/sub namespace).
  - Skip `fanout` and `headers` for v1 — fanout is covered by multiple
    direct bindings; headers is rarely used and adds parse complexity.
- **Pub/sub**: adopt **MQTT-style topic filters** with `/` separator,
  `+` / `#` wildcards. Reserve `$` prefix for broker-internal topics.

**Key decision: a single topic namespace across all three models.**
A log topic `orders.us.paid`, a queue bound to filter `orders.+.paid`,
and a pub/sub subscription to `orders/+/paid` are all addressing the
same name space. Normalize the separator at the ingress — on-wire can
be `.` or `/`, internally one form. See ADR-0004.

### Models in conflict

**Partitioned topics + wildcard subscriptions.** Addressed under
"Ordering," Section 2 above. Wildcard subscribers see per-topic order
but not cross-topic order. Documented, not fixed.

**Reserved-prefix collisions.** MQTT uses `$SYS/`; AMQP uses `amq.`
reserved exchange names; Kafka uses `__consumer_offsets` + similar
double-underscore conventions. Pick one: Holocron already uses the
`_holocron.` prefix via account namespacing; extend it to `$holocron/`
for pub/sub wire to match MQTT expectations. See ADR-0006.

---

## 6. Authentication and authorization

### What each spec defines

**SASL** (RFC 4422, Section 3): framework for pluggable auth mechanisms.
Mechanisms include `PLAIN`, `EXTERNAL`, `SCRAM-SHA-*`, `OAUTHBEARER`.
The negotiation is a few round-trips of opaque tokens; any mechanism
that fits the state machine plugs in.

**SCRAM** (RFC 5802): challenge-response with salted + iterated password
hashing. Broker never sees the password; stores only salt + stored-key.
Best commodity mechanism for username/password without PKI.

**OAUTHBEARER** (RFC 7628): SASL mechanism that wraps an OAuth 2.0
bearer token (RFC 6749). Broker validates the token signature +
claims; delegates identity to the OAuth server.

**TLS 1.3** (RFC 8446): transport encryption. mTLS (Section 4.4.2.4)
provides client auth via certificates. Session resumption (Section 4.6)
reduces handshake cost on reconnect.

**MQTT 5.0**: SASL via `AuthenticationMethod` + `AuthenticationData`
properties (Section 3.1.2.11.9). Enables any SASL mechanism over MQTT.

**AMQP 1.0** (Section 5.3): SASL mandatory for anything but anonymous.
Section 5.3.3 defines the SASL frame types.

**Kafka**: SASL/SCRAM + SASL/OAUTHBEARER + SASL/PLAIN + SASL/GSSAPI, plus
SSL/TLS. Per-resource ACLs (read/write/describe/all on topic/group/
cluster, with resource-pattern matching).

**NATS**: nkeys (Ed25519 identity) + JWT for scoped auth. The broker is
also a JWT issuer. Holocron's current auth design already borrows from
this — Ed25519-signed JWTs per `docs/auth.md`.

### What Holocron should adopt

Holocron already has:
- Ed25519-signed JWT credentials (own scheme).
- Per-topic ACLs driven by `holocron.scopes` claim.
- mTLS via `docs/tls.md`.

For multi-model:

- **Keep the JWT story as the Holocron-native auth model.** It is
  already working, covers scopes, revocation via denylist with SIGHUP
  reload. No reason to redo it.
- **Add SASL as a wire-protocol adapter layer** when we speak MQTT, AMQP,
  or STOMP. The SASL mechanisms (SCRAM, OAUTHBEARER, EXTERNAL via mTLS)
  resolve to a Holocron principal; the rest of the broker doesn't need
  to know a SASL conversation happened.
- **Expand ACL verbs from 3 to 5** to cover queue + pub/sub semantics:
  - `produce` (already exists — maps to publish for all three models).
  - `consume` (already exists — maps to subscribe/read for log + pub/sub).
  - `admin` (already exists — create/delete topic, manage ACLs).
  - **New**: `queue:consume` (allow consuming from a queue — distinct
    because queue ops have ack/nack side effects the log doesn't).
  - **New**: `queue:manage` (create/configure queue, bind to exchange).

### What to avoid

- **Per-mechanism broker-side state.** SASL mechanism objects must be
  pure state machines, not persistent broker objects. Session state
  lives in the auth adapter, not the broker core.
- **A second identity format.** One `Principal` type across all wire
  protocols. The adapter layer resolves SASL → Principal once at
  handshake, and nothing downstream knows SASL exists.

---

## 7. Wire protocols

### What each spec defines

**AMQP 1.0** (ISO/IEC 19464): binary, symmetric peer-to-peer. Frame types:
`open`/`begin`/`attach`/`flow`/`transfer`/`disposition`/`detach`/`end`/`close`.
Rich framing but complex; implementing it well is a serious undertaking.

**AMQP 0-9-1**: binary, synchronous call-response. Older, simpler shape.
RabbitMQ's historical native protocol.

**MQTT 5.0**: binary, compact. Fixed 2-byte header + variable-length
remaining-length + packet-specific payload. Deliberately small for
constrained devices.

**STOMP 1.2**: text, line-oriented. Trivially easy to implement and
debug. Not performance-oriented — every frame is parsed as text.

**Kafka protocol**: binary, length-prefixed. Rich schema per request
type (fetch/produce/metadata/offset-commit/…). Each version adds
request types; backwards compat via version negotiation.

**NATS core wire**: text-based, line-oriented. CONNECT/SUB/PUB/UNSUB.
Very simple, parseable in a page of code.

**WebSocket** (RFC 6455): framing for web clients. Any message protocol
can run over WS. Used by AMQP, MQTT, STOMP, NATS to reach browsers.

**QUIC** (RFC 9000): transport with multiplexed streams + datagrams.
MoQT's substrate.

### What Holocron should adopt

**Priority order** (recommended, not committed — flagged for user
decision in `architecture.md`):

1. **Keep native wire v11** (Holocron's existing binary protocol) as the
   fastest path. Already carries per-partition produce/fetch + consumer
   groups + metadata + create-topic. Extend with queue + pub/sub opcodes.
2. **Add MQTT 5.0** as the first external protocol. Rationale: MQTT is
   the broadest IoT + mobile standard, maps cleanly onto Holocron's
   pub/sub tier, ecosystem of clients is enormous.
3. **Add STOMP 1.2** as the third protocol. Rationale: trivial to
   implement (<500 lines), unblocks every scripting language that doesn't
   have a native client, and it's a credible queue-protocol front door.
4. **Add AMQP 0-9-1** as a later consideration, primarily to be a drop-in
   Rabbit replacement for simple cases. **Skip AMQP 1.0** — the impl
   effort is high and the user base is dominated by one broker (ActiveMQ
   / Azure Service Bus).
5. **HTTP/WebSocket admin API** for ops + web clients. REST for topic/
   queue lifecycle, metrics, auth management. WebSocket upgrade from any
   of the wire protocols above for browser clients.
6. **Kafka protocol compat**: explicit **non-goal**. Holocron's current
   design doesn't speak Kafka wire; adding it is a project of its own
   and dilutes the "Go-native, Kafka-shaped but not wire-compatible"
   thesis.

### What to avoid

- **AMQP 1.0's full type system.** It carries a self-describing type
  encoding (described types, primitives, composite types, 64-bit
  encoding variants). Powerful, but complex. If we ever ship AMQP
  support, limit it to a well-trodden subset.
- **JSON-only wire** for internal or hot paths. Holocron's `docs/wire-v1.md`
  already uses binary framing. CBOR (RFC 8949) is a plausible alternative
  for a self-describing but compact option; see ADR-0007.

---

## 8. Observability

### What each spec defines

**CloudEvents v1.0.x**: `id` + `source` combination provides broker
deduplication; `time`, `type`, `subject` enable routing + correlation
without payload inspection. "Distributed Tracing" extension carries W3C
traceparent + tracestate as context attributes.

**AsyncAPI 3.1.0** (info/servers/channels/operations/messages): declarative
description of what operations an application performs on the broker.
Doesn't describe the broker — describes how clients interact. A natural
target for Holocron SDK / docs generation.

**Problem Details for HTTP APIs** (RFC 9457): standard JSON shape for
HTTP API errors — `type`, `title`, `status`, `detail`, `instance`.
Natural fit for Holocron's admin HTTP + REST surfaces.

### What Holocron should adopt

- **OpenTelemetry semantic conventions for messaging** as the metric +
  trace shape. Propagate W3C traceparent + tracestate through message
  headers on all three models. This is additional to the broker's own
  internal Prometheus metrics (already shipped per `docs/architecture.md`).
- **CloudEvents as the recommended but not enforced message envelope**.
  A record whose value is a CloudEvent JSON payload with `id` + `source`
  + `type` populated unlocks: trace-propagation via distributed-tracing
  ext, subject-based filtering without payload inspection, broker-side
  dedup from `id` + `source` even without idempotent producer.
- **AsyncAPI 3.1** as the SDK-contract description format. Users describe
  their topic/queue/subscription surface in AsyncAPI; Holocron SDK
  codegen can produce typed clients.
- **Problem Details** for the HTTP admin API error shape.

### What to avoid

- **Enforcing CloudEvents on the wire.** The broker is dumb (per
  `docs/architecture.md`); it doesn't parse record payloads. CloudEvents
  is a convention we recommend, not a format we validate.

---

## 9. Data formats

### What each spec defines

**UUIDv7** (RFC 9562, Section 5.7): time-ordered 128-bit identifier, 48-bit
Unix-ms timestamp prefix + 74 random bits. Lexically sortable; collision
resistant; database-index-friendly. Supersedes UUIDv4 for most "create
an ID at the source" use cases.

**CBOR** (RFC 8949): compact binary alternative to JSON. Self-describing;
schema-less; ~15% smaller on typical payloads; faster parse.

**JSON** (RFC 8259): the universal interchange format.

**Problem Details** (RFC 9457): already covered in observability.

### What Holocron should adopt

- **UUIDv7 for message IDs** when the broker generates one (not supplied
  by the publisher). Already a one-line change from Holocron's current
  UUIDv4 generator. Benefits: debuggability (time-sortable in logs),
  B-tree-friendly in downstream stores.
- **CBOR support for the admin wire protocol encoding** as an option
  alongside JSON. Keeps HTTP admin JSON-default but offers CBOR for
  bandwidth-constrained ops (edge deployments). See ADR-0007.
- **JSON everywhere else by default** — docs, config files, admin HTTP.

### What to avoid

- **A new on-disk format change.** Holocron's current `proto/wire.go` +
  segment format are fine. Don't rewrite to CBOR.

---

## Models in genuine conflict — summary table

| Conflict | Models | Resolution |
|---|---|---|
| Redelivery breaks ordering | Queue vs. log | Distinct subscription types on the same log. ADR-0003. |
| Wildcard subscriptions + partitioning | Pub/sub vs. log | Per-matching-topic order only; documented non-guarantee across wildcard matches. ADR-0004. |
| Session expiry vs. retention | Pub/sub vs. log/queue | Per-model retention knobs; don't unify. ADR-0005. |
| Reserved-prefix collisions | MQTT `$SYS/` vs. Kafka `__` vs. AMQP `amq.` | Use `$holocron/` for pub/sub wire; `_holocron.` internally. ADR-0006. |
| QoS 2 complexity | MQTT vs. everything | Accept on MQTT wire, downgrade to QoS 1 internally. ADR-0002. |
| Exchange routing in pub/sub namespace | AMQP exchange + MQTT topic filter | Single topic namespace; exchange = routing policy on top. ADR-0008. |

---

## Deliberate omissions

- **Transactional producers across models** — Kafka KIP-98's full
  two-phase commit. Explicit non-goal for v1.
- **Compaction keyed on message content for queue/pubsub** — Kafka log
  compaction is a log feature; queue/pub/sub don't need it.
- **Hierarchical broker federation** — RabbitMQ shovels, NATS leaf nodes.
  V2+ territory.
- **Clustering across models** — Holocron's existing Raft replication
  stays log-only in v1 of the multi-model expansion. Queue + pub/sub
  are single-node until a dedicated replication wave.
