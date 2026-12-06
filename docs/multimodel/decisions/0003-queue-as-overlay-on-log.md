# ADR-0003 — Queue is an overlay on the durable log, not a separate engine

- **Status**: Accepted (2026-12-06)
- **Date**: 2026-12-06

## Context

Queues and logs appear to have conflicting semantics:

- Log: strict per-partition order; retained by time/size; consumers read
  by offset.
- Queue: competing consumers; per-message ack with redelivery; retained
  until ack; delivery order partially preserved but nacks shuffle.

Spec sources: AMQP 0-9-1 Section 1.1 (queues as competing-consumer
primitives), MQTT 5.0 Section 3.8.3.1 (shared subscriptions —
Rabbit-like queues over MQTT).

## Decision

A queue is **a durable log topic plus a per-message `QueueDelivery`
overlay** that tracks visibility timeout, delivery count, and dead-letter
routing.

- The log carries the message bodies (one segment file per partition,
  as today).
- The `QueueDelivery` overlay tracks state separately in a sibling
  `.queue` directory, CBOR-encoded, append-only, periodically
  compacted.
- `QueueConsumer` is a distinct SDK primitive from `Consumer` — different
  API shape (`Consume/Ack/Nack`) vs. offset commits.

## Consequences

**Positive**:
- One storage story for message bodies.
- Replayable queue — "re-emit everything from yesterday" because the
  log keeps records past ack.
- Reuses Holocron's existing log replication (Raft), retention, and
  recovery.

**Negative**:
- First-attempt delivery preserves order; nacks appear out of order.
  Documented, not fixed.
- Queue state replication is separate from log replication (initially
  single-node; see Milestone 8 in roadmap).
- Dead-letter policy and compaction of acked entries are new primitives
  to design and test.

## Alternatives considered

- **Queue as a separate engine with its own storage**: rejected because
  it triples durability/replication/retention surfaces (see ADR-0001,
  Option B rejection).
- **No queue model at all**: contradicts the stated three-model scope.
