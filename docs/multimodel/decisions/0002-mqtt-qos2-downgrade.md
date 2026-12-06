# ADR-0002 — MQTT QoS 2 accepted on wire, downgraded internally

- **Status**: Accepted (2026-12-06)
- **Date**: 2026-12-06

## Context

MQTT 5.0 Section 4.3.3 defines QoS 2 (exactly-once in-session) via a
four-way handshake: PUBLISH → PUBREC → PUBREL → PUBCOMP. Implementing
this internally requires per-message state until PUBCOMP, which is
costly and most deployments never use QoS 2.

AMQP has `unsettled-on-both` for a similar outcome; Kafka has
transactional producer; NATS JetStream has message-ID dedup. The three
models do not agree on a single exactly-once semantic.

## Decision

- On the **MQTT wire**, accept QoS 2 PUBLISH + perform the handshake
  (PUBREC → PUBREL → PUBCOMP) with the client.
- **Internally**, store the message once and apply best-effort dedup via
  `(session, packet-id)` so that a client retry of PUBLISH within the
  session does not duplicate.
- **Treat the stored message as QoS 1 downstream** — subscribers see
  at-least-once delivery, not exactly-once.
- **Document this as the behavior** in the MQTT adapter's compliance
  notes.

## Consequences

**Positive**:
- MQTT clients that pin QoS 2 continue to work, don't break on connect.
- Implementation cost is bounded: handshake state is per-connection,
  short-lived.
- No new internal exactly-once primitive to design, test, or replicate.

**Negative**:
- Not strictly MQTT 5.0 compliant with respect to downstream delivery.
  Users relying on QoS 2's end-to-end exactly-once semantics must look
  elsewhere.
- Compliance test suites (Paho) that assert on end-to-end QoS 2 behavior
  may fail. Acceptable: the "Required" subset of Paho conformance does
  not strictly require QoS 2 exactly-once downstream.

## Alternatives considered

- **Reject QoS 2 PUBLISH with `Not Authorized`**: breaks clients that
  can't negotiate QoS down.
- **Implement QoS 2 end-to-end**: too expensive for its value. Would
  require a parallel per-message state table at every subscriber.
