# ADR-0010 — Queue state storage and compaction

- **Status**: Accepted (2026-12-06)
- **Date**: 2026-12-06

## Context

Queue delivery state (which messages have been delivered to which
consumer, with visibility timeouts and delivery counts) is new on-disk
state not covered by Holocron's existing segment format.

## Decision

- **Storage format**: append-only CBOR records in a sibling `.queue`
  directory per topic. Each record is a delivery-state transition:
  `delivered`, `acked`, `nacked`, `visibility-reset`, `dead-letter`.
- **Recovery**: on broker restart, replay the `.queue` log and
  reconstruct the in-memory `QueueDelivery` map.
- **Compaction**: a background pass folds acked and dead-lettered
  entries out of the log once per retention cycle (default: every 5
  minutes or at 10× the live-state size, whichever hits first).
- **fsync policy**: inherits the topic's log fsync policy. An ack is
  durable once the ack-transition record is flushed.

## Consequences

**Positive**:
- Reuses the log append + recovery pattern Holocron already has (proven
  with `-race` under Jepsen-style chaos tests via `hashicorp/raft`).
- Compaction keeps steady-state size bounded.
- Durability of ack is a first-class property.

**Negative**:
- Ack-heavy workloads write 2× (the message body in the segment log +
  the delivery state in the queue log). Mitigation: batched writes +
  compaction keep steady-state size bounded.
- New file format to document + conformance-test.

## Alternatives considered

- **Store delivery state in the segment log** (rewrite records with
  `acked` flag): rejected because it defeats the append-only invariant
  and breaks replication.
- **Store delivery state in BoltDB or similar KV**: rejected because it
  adds a dependency and a second durability + replication story.
- **Keep all delivery state in memory only**: rejected because the
  queue model requires durable ack semantics.
