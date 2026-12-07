# Multi-model broker — design record

**Status: Accepted 2026-12-06.** The 12 ADRs under [`decisions/`](decisions/) are all **Accepted**, and milestones **M1 (queue), M2 (pub/sub), M3 (QoS / sessions), and M4 (MQTT 5.0 wire adapter)** have shipped. **M5+ remain open** on [`roadmap.md`](roadmap.md). This directory is now the design record for the shipped multi-model surface, not an approval-gated proposal.

The question this package answers:

> *If Holocron is to support three messaging models — queue
> (RabbitMQ/AMQP-shaped), log (Kafka-shaped, Holocron's current
> primitive), and lightweight pub/sub (MQTT/NATS-shaped) — what is the
> shared core, what are the delivery / ordering / flow-control
> semantics per model, and what is the smallest-useful-slice path to
> ship it?*

The log-only operating contracts in [`docs/architecture.md`](../architecture.md) and [`docs/roadmap.md`](../roadmap.md) are still authoritative for the log tier; this directory documents the queue and pub/sub tiers that were layered on top.

## Read in this order

1. **[`architecture.md`](architecture.md)** — Phase 2 (current state) +
   Phase 3 (options comparison, recommended design, diagrams).
   **Ends with 8 questions the user must answer before implementation.**
2. **[`spec-review.md`](spec-review.md)** — Phase 1: the spec research
   underlying the architecture, organized by design concern (delivery,
   ordering, flow control, sessions, routing, auth, wire, obs, data).
3. **[`testing-strategy.md`](testing-strategy.md)** — Phase 4: TDD
   unit boundaries, property tests, conformance per wire protocol,
   crash + durability, deterministic simulation, benchmark targets.
4. **[`roadmap.md`](roadmap.md)** — eight milestones from
   "architecture approval" through "replicated queue/pubsub",
   each shippable as a developer tool.
5. **[`decisions/`](decisions/)** — twelve ADRs, all **Accepted 2026-12-06**:

   | ADR | Decision |
   |---|---|
   | [0001](decisions/0001-tiered-shared-plane.md) | Tiered architecture with shared plane |
   | [0002](decisions/0002-mqtt-qos2-downgrade.md) | MQTT QoS 2 accepted on wire, downgraded internally |
   | [0003](decisions/0003-queue-as-overlay-on-log.md) | Queue is an overlay on the durable log |
   | [0004](decisions/0004-single-topic-namespace.md) | Single topic namespace; MQTT-style wildcards |
   | [0005](decisions/0005-session-expiry-model.md) | Session expiry per-session; retention per-topic |
   | [0006](decisions/0006-reserved-prefix.md) | Reserved topic prefixes (`_holocron.` + `$holocron/`) |
   | [0007](decisions/0007-wire-encoding-binary-primary-cbor-option.md) | Binary wire primary; CBOR optional for admin |
   | [0008](decisions/0008-exchange-model-simplified-amqp.md) | Queue bindings: `direct` + `topic` only |
   | [0009](decisions/0009-acl-verb-expansion.md) | Five ACL verbs (add `queue:consume`, `queue:manage`) |
   | [0010](decisions/0010-queue-state-retention-compaction.md) | Queue state: sibling `.queue` log, CBOR records |
   | [0011](decisions/0011-slow-consumer-drop-with-promote.md) | Ephemeral tier drops on slow consumer; opt-in promote |
   | [0012](decisions/0012-ordering-enforcement-per-partition.md) | Broker-enforced per-partition ordering across all models |

## Headline recommendation

Adopt **Option C — tiered**: a durable tier (Holocron's current
partitioned log + queue overlay) and an ephemeral tier (in-memory
subject router), sharing one auth/routing/session/wire plane. This is
the NATS JetStream shape, adapted to keep Holocron's existing
competitive thesis (real per-partition ordering broker-enforced, not
publisher-side).

The smallest useful next step is **Milestone 1: ship queue semantics as
an overlay on the existing log**. It validates the tiered bet without
introducing a second engine, and lands something a developer could use
to replace a local RabbitMQ in CI.

## What's shipped vs. open

- **Shipped:** M1 (queue overlay on log), M2 (pub/sub subject router + wildcards + wire v12 opcodes), M3 (session primitive + QoS 1 + retained + credit flow + persistence), M4 (MQTT 5.0 wire adapter, WebSocket, Paho conformance gate).
- **Open:** M5 (STOMP 1.2 + HTTP data plane), M6 (fault-injection + inspector TUI + developer-mode polish), M7 (OTel + CloudEvents + AsyncAPI), M8 (queue + pubsub clustering). See [`roadmap.md`](roadmap.md) for scope per milestone.

Design answers for the eight questions that gated approval are recorded in [`questions-answered.md`](questions-answered.md).
