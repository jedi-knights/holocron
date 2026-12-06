# ADR-0006 — Reserved topic prefixes

- **Status**: Accepted (2026-12-06)
- **Date**: 2026-12-06

## Context

Spec conventions for broker-internal topics differ:
- MQTT: `$SYS/` (de facto, not formally normative).
- Kafka: `__consumer_offsets`, `__transaction_state` (double-underscore).
- AMQP 0-9-1: `amq.` prefix for reserved exchanges.
- NATS: `$G.` and `_INBOX.` by convention.

Holocron already uses the `_holocron.` prefix for internal topics via
account namespacing.

## Decision

Two reserved prefixes:
- **`_holocron.`** — internal metadata topics (schema registry
  storage, consumer-group offsets, idempotent-producer dedup table).
  Not visible on any wire protocol by default.
- **`$holocron/`** — MQTT-wire-visible broker-introspection topics
  (e.g. `$holocron/subscribers/count`). Matches MQTT's `$SYS/`
  convention but namespaced to avoid collisions with brokers users
  might federate with.

Clients cannot create topics with either prefix. The broker treats
either as a `StatusInvalidRequest`.

## Consequences

**Positive**:
- MQTT clients expecting `$`-prefixed broker topics have a place to
  look.
- Internal topics stay invisible to clients unless they explicitly
  query for them.
- No surprise collisions between user topics and broker metadata.

**Negative**:
- A client that legitimately wants to create a topic with one of these
  prefixes (unlikely) cannot.

## Alternatives considered

- **Use only one prefix**: rejected because internal (never visible) vs.
  introspection (visible via MQTT) are genuinely different categories.
- **Use `$SYS/` to match MQTT exactly**: rejected because a user who
  federates Holocron with a Mosquitto bridge would see conflicting
  `$SYS/` namespaces.
