# ADR-0011 — Ephemeral tier drops on slow consumer by default; opt-in promotion

- **Status**: Accepted (2026-12-06)
- **Date**: 2026-12-06

## Context

On the ephemeral pub/sub tier (QoS 0), a subscriber that can't keep up
with incoming messages has three possible treatments:

1. **Block the publisher** (backpressure propagates). Breaks the
   fire-and-forget semantic of QoS 0 and lets one slow subscriber
   degrade the whole topic.
2. **Disconnect the slow subscriber** (NATS core's choice). Simple but
   surprising; the subscriber silently loses its subscription.
3. **Drop messages to that specific subscriber** (Mosquitto's choice,
   with configurable queue depth per client). Loses messages but
   preserves the system's health.

## Decision

- **Default**: drop messages to the slow subscriber. The drop is
  observable via per-subscriber metric `pubsub_dropped_total` labeled
  by `(topic, session)` and a structured log event at a configurable
  threshold.
- **Opt-in per subscription**: upgrade to **QoS 1** (promote to durable
  tier) when drop rate exceeds a threshold. The subscriber transparently
  gets a durable buffer; publishers see no change.
- **Not a default**: blocking the publisher. Explicit non-choice.

## Consequences

**Positive**:
- QoS 0 fire-and-forget remains truly fire-and-forget.
- Operators have a clear signal (`pubsub_dropped_total`) to detect
  and act on slow consumers.
- Promotion gives users a correctness escape hatch without a protocol
  change.

**Negative**:
- Dropped messages are not recoverable. Users not watching the metric
  silently lose data.
- Promotion-on-threshold adds dynamic behavior that is harder to reason
  about than a static choice. Mitigation: make the threshold configurable
  and explicit; log every promotion.

## Alternatives considered

- **Block the publisher**: rejected (see Context 1 above).
- **Always promote to QoS 1**: rejected because it defeats the
  "ephemeral tier pays ephemeral costs" invariant from ADR-0001.
