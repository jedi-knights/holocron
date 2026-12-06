# Multi-model roadmap — proposal

**Status: Proposed.** Phase 4 continuation. This is the incremental
milestone plan that the user approves (or rewrites) before any code
lands. The existing [`docs/roadmap.md`](../roadmap.md) remains the live
roadmap for the log-only broker.

Design principles:

- **Each milestone ships something usable as a developer tool.** No
  "foundational refactor" milestones with no user-visible outcome.
- **Start from the smallest useful slice.** The first milestone adds a
  single new primitive end-to-end; do not design-ahead the engine for
  Milestones 4+ in Milestone 1.
- **Explicit non-goals per milestone.** If it isn't on the list for this
  milestone, it isn't being deferred — it's not even being thought about.
- **Each milestone has an acceptance gate.** User-facing demo + the
  specific tests from [`testing-strategy.md`](testing-strategy.md) that
  must pass.

The sizing below assumes one maintainer working with Claude Code, not a
team. Calendar time depends on the user's availability and is **not
committed**.

---

## Milestone 0 — Architecture approval (no code)

**Goal**: user approves (or rewrites) the architecture proposal.

**Work**:
- User reviews [`architecture.md`](architecture.md), [`spec-review.md`](spec-review.md),
  [`testing-strategy.md`](testing-strategy.md), this file, and the ADRs.
- User answers the questions at the end of [`architecture.md`](architecture.md#questions-for-the-user-block-before-implementation).
- If "pivot of Holocron": `README.md` + `docs/comparison.md` rewrites are
  part of Milestone 1.
- If "separate project in this repo": a new `./mux/` (or similar)
  top-level module is created; everything below happens inside it.

**Acceptance**: ADRs marked **Accepted** (not Proposed) by the user.
Questions in [`architecture.md`](architecture.md#questions-for-the-user-block-before-implementation)
answered.

**Non-goals**: any production code.

---

## Milestone 1 — Queue model on the existing durable tier

**Goal**: ship queue semantics (publish + consume + ack + nack + DLQ
+ visibility timeout) on top of the existing partitioned log. **No new
wire protocol, no new transport, no pub/sub tier yet.** This is the
smallest useful slice that proves the tiered-architecture bet.

**Scope in**:
- New `broker/internal/queue` package implementing the `QueueDelivery`
  table (visibility timeout, max delivery count).
- New SDK API: `sdk.NewQueueConsumer(topic, options)` with `Consume`,
  `Ack`, `Nack`, `AckAll`.
- New opcodes on the native wire v12: `OpQueueConsume`, `OpQueueAck`,
  `OpQueueNack`, `OpQueueCreate`. Wire v12 announces itself in handshake;
  v11 clients continue to work for log opcodes (backwards-compat
  path).
- `holocronctl queue list|inspect|peek|replay`.
- `holocronctl` acceptance demo: create queue, publish N messages via
  SDK, consume with ack + nack, observe DLQ.

**Scope out** (non-goals):
- Pub/sub tier. Not even scaffolding.
- MQTT / STOMP / AMQP wire.
- Queue replication (queue state is single-node for v1; lives on the
  Raft-leader node for a topic — moved on failover but not replicated).
- Fault-injection middleware.
- AMQP link-credit flow control (initial queue consume uses the same
  pull-based `MaxRecords` + `MaxWaitMs` as log fetch; credit is
  Milestone 3).

**Testing gate** (per [`testing-strategy.md`](testing-strategy.md)):
- All queue unit tests pass.
- Properties 6–9 (queue no-loss, visibility, redelivery, order) hold
  under `rapid` property tests.
- Crash tests under all three `fsync` policies.
- New bench suite `bench/queue_test.go` with the benchmark targets
  from `testing-strategy.md` Section 6.

**Deliverable**: `holocronctl queue create test-q; holocronctl queue
publish test-q --count 100; holocronctl queue consume test-q --ack`.

**Audience**: developer tool for people who need a Rabbit-shaped queue
in a Go monorepo without spinning up RabbitMQ.

---

## Milestone 2 — Ephemeral pub/sub tier + topic namespace unification

**Goal**: QoS 0 pub/sub works end-to-end with MQTT-style wildcards.

**Scope in**:
- New `broker/internal/pubsub` package with the in-memory subject-tree
  router (`+` / `#` wildcard match).
- Unified topic namespace: a single `(account, name)` space across
  log/queue/pubsub; disambiguation at subscription time. ADR-0004.
- New SDK API: `sdk.NewPubSubSubscriber(filter, callback)`,
  `sdk.PubSubPublish(topic, payload)`.
- New wire v12 opcodes: `OpPubSubPublish`, `OpPubSubSubscribe`,
  `OpPubSubUnsubscribe`.
- QoS 0 only. No sessions yet.
- `holocronctl pubsub tree` — print the current subscription tree
  (debug / introspection).
- Slow-consumer drop with `pubsub_dropped_total` metric.

**Scope out**:
- QoS 1 / durable sessions. (Milestone 3.)
- MQTT wire. (Milestone 4.)
- Retained messages. (Milestone 3.)

**Testing gate**:
- Properties 10–12 (fan-out, wildcard match, shared-subscription
  fairness) hold.
- Bench target: `BenchmarkPubSub_QoS0_100Subscribers_Network/1KiB` ≤
  50 µs p50.

**Deliverable**: a dev-tool pub/sub that beats "stand up a NATS
container" for the "I need fan-out in CI" use case.

---

## Milestone 3 — QoS 1, sessions, retained, credit-based flow control

**Goal**: production-credible pub/sub + production-credible queue flow
control.

**Scope in**:
- MQTT-style sessions keyed by Client ID with declared expiry
  (ADR-0005).
- QoS 1 pub/sub via session-promoted durable buffer: a subscriber that
  requests QoS 1 gets a hidden durable topic that the broker publishes
  to on their behalf.
- MQTT-style retained messages (per ADR-0002): one retained message
  per topic, delivered to new subscribers at subscribe time.
- AMQP-style link credit for queue consume: `OpQueueFlow(credit=N)`;
  broker enforces inflight-cap.
- Session table persisted to disk; expires after `session-expiry-ms`
  offline.

**Scope out**:
- MQTT wire adapter. (Milestone 4.) The new primitives above are
  available over native wire v12 first.

**Testing gate**:
- Property 13 (session resume) holds.
- Crash test: session state survives SIGKILL + restart.
- Bench target: `BenchmarkPubSub_QoS1_SessionResume_1k_Inflight` ≤
  500 ms.

**Deliverable**: Holocron is now a credible internal pub/sub +
queue broker. Still native-wire-only.

---

## Milestone 4 — MQTT 5.0 wire adapter

**Goal**: any MQTT 5.0 client works against Holocron for pub/sub
(primary) + shared subscriptions for queue-like semantics (secondary).

**Scope in**:
- MQTT 5.0 TCP + WebSocket listener behind a configurable port
  (default 1883 / 8883 for TLS).
- SASL via MQTT 5.0 `AuthenticationMethod` property (Section
  3.1.2.11.9), resolving to a Principal via the existing JWT/mTLS
  path.
- Full MQTT 5.0 compliance for QoS 0 + QoS 1. QoS 2 accepted on wire,
  downgraded to QoS 1 semantics internally (ADR-0002).
- Shared subscriptions (`$share/{group}/{filter}`) map onto the
  existing queue overlay.
- Eclipse Paho conformance tool passing 100% of "Required" tests.

**Scope out**:
- STOMP / AMQP. (Milestone 5+.)

**Testing gate**:
- Paho conformance gate in CI.
- External smoke test: `mosquitto_pub` and `mosquitto_sub` against
  Holocron — basic pub/sub works.

**Deliverable**: Holocron is a drop-in MQTT 5.0 broker for the
QoS 0/1 use cases. Mosquitto replacement for "I need a broker in my
IoT dev loop."

---

## Milestone 5 — STOMP 1.2 wire adapter + HTTP data plane

**Goal**: cover the scripting-language ecosystem.

**Scope in**:
- STOMP 1.2 over TCP + WebSocket. All frame types from the STOMP 1.2
  spec.
- HTTP REST data-plane: `POST /topics/{name}/publish`,
  `GET /topics/{name}/subscribe` (Server-Sent Events).
- OpenAPI spec for the HTTP data + admin surface.
- Schemathesis conformance tests passing.

**Scope out**:
- AMQP. (Later, demand-driven.)

**Deliverable**: Python / Ruby / Bash scripts can publish + subscribe
without a native client.

---

## Milestone 6 — Fault injection + inspector TUI + developer-mode polish

**Goal**: the "zero-config dev tool" audience gets everything promised in
[`architecture.md`](architecture.md#developer-tool-features).

**Scope in**:
- `--inject-faults` middleware: delay, drop, duplicate, force-redeliver.
  Admin API + `holocronctl fault ...` CLI.
- Bubbletea TUI: `holocronctl tui` shows live topics / queues /
  subscriptions / sessions with drill-down.
- `--profile=dev|prod` flag with the defaults described in the
  architecture.
- Zero-config launch verified in CI (`docker run holocron:latest`
  publishes + consumes in < 3 seconds end-to-end).

**Scope out**:
- Any new protocol or primitive.

**Deliverable**: `docker run jedi-knights/holocron` is a one-step dev
broker that covers all three models.

---

## Milestone 7 — Observability + CloudEvents + AsyncAPI integrations

**Goal**: match the observability contract production users expect.

**Scope in**:
- OpenTelemetry messaging semantic conventions on every tier.
- W3C traceparent propagation through message headers.
- CloudEvents binding adapter (structured + binary modes) as an opt-in
  envelope.
- AsyncAPI 3.1 document generated from an explicit topic/queue/channel
  declaration file.
- `vs-rabbitmq.md`, `vs-nats-core.md`, `vs-mosquitto.md` benchmark docs.

**Deliverable**: Holocron produces OTel traces + Prometheus metrics
that integrate with the standard observability stack without extra
work.

---

## Milestone 8 — Queue + pubsub clustering (replicated)

**Goal**: multi-node durability for queue + pubsub, matching the log
tier's existing Raft replication.

**Scope in**:
- Queue state replicated via per-queue Raft (reusing
  `hashicorp/raft`).
- Session state replicated via gossip (eventually consistent — session
  resume may briefly see stale subscription list; documented).
- Failover testing.

**Note**: scope and sequencing here depend on what Milestone 1–7
production users ask for. The design above assumes we don't commit to
clustering before there's a user with that need.

---

## Non-goals across the roadmap

These are **not** deferred — they are not on the plan at all. Adding
any of them is a scope-expansion conversation.

- Kafka wire-protocol compatibility.
- AMQP 1.0 support.
- Transactional producers across models.
- Hierarchical broker federation (leaf nodes, shovels).
- Content-keyed compaction for queue / pubsub topics.
- Tiered S3-backed storage.
- Per-message TTL beyond retention windows.
- MQTT bridge mode (Holocron as an MQTT bridge between brokers).

---

## What this roadmap explicitly values

The pattern across milestones: **every milestone ships a usable
tool**. There is no milestone where the user hands you a 2-week delay
to "set up the engine first." The queue model lands on the existing
log (Milestone 1), the pub/sub tier lands against the native wire
first (Milestone 2), MQTT wires on top of a working pub/sub tier
(Milestone 4), etc. Each step produces a demo + a new user you could
plausibly onboard.

The pattern across non-goals: **say no loudly and early**. A multi-
model broker with no non-goals turns into a universal broker, which
is a 10-year project with no shipping date. The thesis is "one
broker that covers the three models you actually need in a monorepo
dev loop + credible production," not "one broker that replaces every
broker."
