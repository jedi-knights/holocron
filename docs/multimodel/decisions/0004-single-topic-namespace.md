# ADR-0004 — Single topic namespace; MQTT-style wildcards

- **Status**: Accepted (2026-12-06)
- **Date**: 2026-12-06

## Context

Three models have three naming conventions:
- Kafka / Holocron log: flat `topic` name, no hierarchy, no wildcards.
- MQTT: `/`-separated hierarchy, `+` + `#` wildcards.
- NATS: `.`-separated hierarchy, `*` + `>` wildcards.
- AMQP 0-9-1: exchange + routing-key, topic exchange uses `#` + `*`
  wildcards.

We need subscribers to use wildcards without creating a second namespace.

## Decision

- **One namespace per account.** A given `(account, name)` pair refers
  to at most one topic across log/queue/pubsub. Attempting to create a
  log topic named `X` when a pubsub topic `X` exists is rejected.
- **MQTT-style wildcards**: `/` separator, `+` single-level, `#`
  multi-level, inside subscription filters. NATS-style `.` / `*` / `>`
  is normalized on ingress to the MQTT shape.
- **No wildcards in topic names themselves** — only in filters.
- **Wildcard subscriptions do not guarantee cross-topic ordering.**
  Documented as such.

## Consequences

**Positive**:
- One mental model for naming across all three models.
- MQTT clients can subscribe to filters that match log topics directly
  — no re-publishing from log to pubsub required.
- Wildcard support unlocks SDK ergonomics ("subscribe to all orders")
  without broker-side routing tables.

**Negative**:
- Cross-topic ordering is explicitly not a guarantee. This surprises
  users coming from a single-queue mental model.
- The normalization step (dot → slash separator) adds a small ingress
  cost and a documentation burden.

## Alternatives considered

- **Separate namespace per model**: rejected because users want to
  subscribe to "all my orders topics" regardless of whether each is a
  log or a queue.
- **Keep NATS-style `*` / `>`**: rejected in favor of MQTT because the
  SDK + wire protocol priority order puts MQTT ahead of NATS wire.
