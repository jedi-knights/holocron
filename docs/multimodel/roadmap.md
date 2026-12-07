# Multi-model roadmap

**Status: Accepted 2026-12-06 — M1–M4 shipped, M5+ open.** Queue (M1), pub/sub (M2), QoS + sessions (M3), and the MQTT 5.0 wire adapter (M4) have all landed on `main`. M5–M8 remain the current plan. [`docs/roadmap.md`](../roadmap.md) is the top-level roadmap across every capability wave; this file is the multi-model-specific milestone breakdown.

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

**Shipped (slices 1–43)** — grouped by compliance surface:

*Transport + handshake*
- ✅ MQTT 5.0 TCP listener on a configurable port (slice 2, embed/holocrond wiring in slice 6). Default conventional values 1883/8883.
- ✅ TLS wrapping on the MQTT port (slice 9, `--mqtt-tls-*` daemon flags).
- ✅ Server-assigned ClientIDs (slice 11).
- ✅ Keep-alive timeout at 1.5× KeepAlive (slice 12).
- ✅ CONNECT `UserName`/`Password` auth hook (slice 33); file-backed credentials via `--mqtt-credentials-file` (slice 34).

*Delivery*
- ✅ Full MQTT 5.0 compliance for QoS 0 + QoS 1 (slices 3, 4). QoS 2 accepted on wire and down-graded to QoS-1 internally per ADR-0002 (slice 8).
- ✅ QoS-1 inflight state survives disconnect via the session store — `CleanStart=0` reconnect replays DUP=1 (slice 5).
- ✅ Session takeover: second CONNECT with the same ClientID closes the prior conn (slice 13).
- ✅ Shared subscriptions `$share/{group}/{filter}` with round-robin fan-out (slice 7).
- ✅ Retained messages (slices 3, 21, 22 — RetainHandling 0/1/2 all honored).
- ✅ Will messages with clean/ungraceful disconnect semantics + `Disconnect-With-Will-Message` reason code (slices 10, 16). Will Delay Interval honored with reconnect cancellation per Section 3.1.3.2.2 (slice 25).
- ✅ `NoLocal` + `RetainAsPublished` subscription options honored at delivery (slice 24).
- ✅ Session Expiry Interval on DISCONNECT (slice 27).

*Properties*
- ✅ Topic Alias both directions (slices 14, 15).
- ✅ Subscription Identifier echo on outbound PUBLISH (slice 17).
- ✅ Message Expiry Interval: decode, store on the router, decrement on each delivery (slices 28, 32).
- ✅ Payload Format Indicator pass-through (slice 29).
- ✅ Response Topic + Correlation Data pass-through for request/reply flows (slice 30).
- ✅ User Property pass-through on PUBLISH (slice 31).

*Capability advertisement + safety*
- ✅ CONNACK capability advertisement: Wildcard, Subscription Identifier, Shared Subscription, Maximum Packet Size, Receive Maximum (slices 18, 19, 20).
- ✅ Maximum Packet Size enforcement + inbound DoS guard (slice 19).
- ✅ Receive Maximum: concurrent-QoS-2 cap (slice 20).
- ✅ Server-initiated DISCONNECT with Reason Codes (slice 26).

*Observability (`$SYS/broker/*` per Section 4.7.2)*
- ✅ `$SYS/broker/version` — broker identity (slice 35).
- ✅ `$SYS/broker/uptime` — whole seconds since Listen (slice 37).
- ✅ `$SYS/broker/clients/{connected,total,maximum}` — gauge, monotonic cumulative CONNECTs, peak-concurrent watermark (slices 36, 38, 39).
- ✅ `$SYS/broker/messages/{received,sent}` — cumulative PUBLISH ingress + egress counters (slices 40, 41).
- ✅ `$SYS/broker/subscriptions/count` — active subscription records across all conns (slice 42).
- ✅ `$SYS/broker/retained/count` — current retained-store size via `pubsub.Router.RetainedCount()` (slice 43).
- ✅ `$SYS/broker/bytes/{received,sent}` — cumulative on-wire ingress + egress byte counters across every MQTT packet type (slice 44).

*CI validation*
- ✅ External `mosquitto_pub` / `mosquitto_sub` smoke test in CI. Catches wire-level drift the in-tree Go harness (which uses the same encoder on both sides) can structurally miss (slice 45).
- ✅ MQTT WebSocket upgrade smoke test in CI. Drives the RFC 6455 handshake via curl against a live `holocrond --mqtt-ws-listen` and asserts on the 101 response + headers (slice 47).
- ✅ Python Paho MQTT 5.0 conformance gate in CI. Drives property pass-through (User Property, Response Topic, Correlation Data) at QoS 1 and a retained-replay round-trip through the reference paho-mqtt client. Caught the Section 3.3.1.3 retained-replay `Retain=1` bug it now gates against (slice 48).

*Transports*
- ✅ MQTT-over-WebSocket listener per Section 6 + RFC 6455. Hand-rolled transport (~250 LOC, no deps), handles masking + ping/pong + close, binary-only. `Listener.ListenWebSocket(addr, path, opts...)` returns the bound address; `WithTLS` wraps for `wss://` (slice 46). Daemon flags `--mqtt-ws-listen` / `--mqtt-ws-path` and `embed.Broker.ListenMQTTWebSocket` ship the WS transport end-to-end — MQTT TCP and WS share the same `mqtt.Listener`, so sessions, router, and `$SYS` state are unified across transports (slice 47).

*Enhanced authentication*
- ✅ CONNECT with `Authentication Method` property is rejected with CONNACK Reason=`BadAuthenticationMethod` (0x8C) per Section 4.12.1; `Authentication Data` without `Authentication Method` is rejected with Reason=`ProtocolError` (0x82) per Section 3.1.2.11.9. The broker does not yet negotiate any SASL-style method via AUTH-frame exchange — clients that need enhanced auth get a well-formed rejection, clients that leave the method unset stay on the shipped `UserName`/`Password` path (slice 49). A full AUTH-frame state machine with pluggable method handlers is a follow-on if demand surfaces.

**M4 complete.** Every deferred item from slice 22's status snapshot has shipped. The remaining enhanced-auth work (full SASL-style AUTH-frame exchange) is on the follow-on list below, not on the M4 critical path.

**Testing gate (shipped)**:
- `go test -race ./broker/internal/mqtt/...` — every slice covered by end-to-end acceptance tests that drive real TCP sockets against `embed.NewMemory().ListenMQTT`.
- 40+ scenarios covering CONNECT variants + auth, QoS 0/1/2, session takeover + expiry, Will delivery + delay, Topic Alias, retained + RetainHandling, PFI + Response Topic + Correlation Data + User Property, Message Expiry decrement, Server-DISCONNECT reason codes, keep-alive, max packet size, Receive Maximum, enhanced-auth rejection, and every `$SYS/broker/*` retained publish.
- CI gates: in-tree Go race, wire-fixtures drift, `mosquitto_pub`/`mosquitto_sub` round-trip, WebSocket upgrade handshake, and Python Paho MQTT 5.0 conformance (property pass-through + retained replay).

**Deliverable (shipped)**: Holocron is a drop-in MQTT 5.0 broker for the QoS 0/1/2 + shared-subscription use cases over TCP, TLS, WebSocket, and secure WebSocket, with full property pass-through, Section 4.7.2 `$SYS/broker/*` observability, operator-facing auth via `UserName`/`Password` plus a credentials file, and standards-compliant rejection of enhanced-auth clients until a pluggable AUTH-frame handler lands.

**Follow-on (post-M4)**:
- Full SASL-style AUTH-frame state machine with a pluggable `embed.WithMQTTEnhancedAuth` handler so operators can wire SCRAM, OAuth bearer, or custom methods without changing the broker.

**Scope out**:
- STOMP / AMQP. (Milestone 5+.)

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
