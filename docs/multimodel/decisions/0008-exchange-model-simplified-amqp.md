# ADR-0008 — Queue bindings use simplified AMQP exchange model

- **Status**: Accepted (2026-12-06)
- **Date**: 2026-12-06

## Context

AMQP 0-9-1 (Section 1.1) defines four exchange types: `direct` (exact
routing-key match), `topic` (wildcard routing-key), `fanout` (ignore
routing key), `headers` (match on message properties).

For the queue model, we need a routing surface — a publisher sends to
a logical exchange, which binds to one or more queues based on routing
key.

## Decision

Support **two exchange types** for queues:

- **`direct`**: exact routing-key match. The default. Publisher sets
  `routing-key`; queue bindings specify a key to match exactly.
- **`topic`**: wildcard routing-key match using the same MQTT-style
  wildcards as pub/sub subscriptions (`+` single-level, `#` multi-level).
  Consistent with ADR-0004.

**Skip** `fanout` and `headers`:
- `fanout` is a special case of `direct` with multiple bindings — the
  same routing key bound to N queues. No new primitive needed.
- `headers` is rarely used and adds significant parse complexity on
  every publish. Defer indefinitely.

## Consequences

**Positive**:
- One wildcard syntax across pub/sub + queue routing.
- Two exchange types instead of four — simpler to implement and
  document.
- Compatibility with the majority of AMQP 0-9-1 usage in the wild.

**Negative**:
- RabbitMQ users relying on `headers` exchanges cannot migrate without
  changing their routing model.
- `fanout` is slightly less ergonomic (users must create N bindings
  instead of one fanout).

## Alternatives considered

- **Support all four AMQP 0-9-1 exchange types**: rejected on
  implementation cost vs. real usage.
- **No exchange concept at all; direct queue publish**: rejected because
  routing is the point of a queue broker — otherwise it's just a log.
