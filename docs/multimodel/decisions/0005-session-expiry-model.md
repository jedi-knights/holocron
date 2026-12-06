# ADR-0005 — Session expiry is per-session; retention is per-topic

- **Status**: Accepted (2026-12-06)
- **Date**: 2026-12-06

## Context

Session expiry (MQTT 5.0 Section 3.1.2.11.2) and topic retention
(Kafka-style time + size) are different concepts that users conflate:

- Session expiry: how long an offline subscriber's state survives. If a
  subscriber disconnects, how long do we hold their pending QoS 1
  messages?
- Topic retention: how long records stay on disk regardless of
  subscribers.

A log topic retains records for 7 days no matter who reads them. A
pub/sub session with 5-minute expiry drops its buffered QoS 1 messages
after 5 minutes offline, even though the source topic may still have
those records.

## Decision

- **Session expiry is a session-level setting**, declared by the client
  on connect (MQTT 5.0 style). Default 5 minutes. Max configurable.
- **Retention is a topic-level setting**, declared at topic create
  time. Independent of sessions.
- **For QoS 1 pub/sub**: the durable session buffer is a hidden topic
  per-session. It has retention = session expiry (not the source
  topic's retention). When the session expires, the buffer topic is
  garbage-collected.

## Consequences

**Positive**:
- Clear separation of concerns; each knob does exactly one thing.
- Operators can set retention for correctness (compliance, audit) and
  session expiry for ergonomics (reconnect-friendliness) independently.

**Negative**:
- Two retention conversations instead of one. Operators learning the
  system must learn both.

## Alternatives considered

- **Unified "retention" setting**: rejected because the use cases are
  genuinely different.
- **No session expiry (sessions last forever)**: rejected because
  stale sessions accumulate state without ever being cleaned.
