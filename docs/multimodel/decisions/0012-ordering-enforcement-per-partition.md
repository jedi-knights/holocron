# ADR-0012 — Ordering is broker-enforced per-partition; not publisher-side

- **Status**: Accepted (2026-12-06)
- **Date**: 2026-12-06

## Context

This is Holocron's existing competitive thesis against NATS JetStream
(see `docs/comparison.md`). Carrying it forward into the multi-model
expansion is not a new decision — it's a reaffirmation that extends
to the queue and pub/sub tiers.

NATS JetStream places messages on streams via publisher-side subject
hashing. The Jepsen 2.12.1 analysis documented ordering loss under
truncation. Holocron enforces ordering via broker-side single-writer
per partition.

## Decision

- **Durable tier**: per-partition single-writer invariant holds. Log and
  queue topics both inherit this. Reaffirms the existing architecture
  rule.
- **Queue model**: first-attempt delivery preserves per-partition order;
  nacks cause out-of-order redelivery and are explicit, not silent.
- **Pub/sub model**: per-subscriber FIFO within each matched topic;
  wildcard subscriptions cross-topic are documented as unordered
  (ADR-0004).
- **Publisher-side partitioning stays available** (the `sdk.Partitioner`
  interface Holocron already has), but it is a *routing hint* — the
  broker still enforces strict order on whatever partition receives
  the message.

## Consequences

**Positive**:
- Holocron's main differentiator against NATS JetStream extends
  cleanly across all three models.
- Queue consumers get predictable first-attempt order, which simplifies
  reasoning about downstream state.
- Users who need strict ordering (audit logs, event sourcing) have a
  story for all three models.

**Negative**:
- Queue redelivery still appears out of order (nacks). Not fixable
  without buffering, which contradicts the credit-flow model from
  Section 3 of the spec review.
- The single-writer invariant is a scaling ceiling — one partition
  can only go as fast as one writer. Mitigated by partition fan-out
  the way Kafka handles it.

## Alternatives considered

- **Publisher-side ordering (NATS JetStream style)**: rejected because
  it's the opposite of Holocron's thesis.
- **Per-record ordering (everything is strictly ordered everywhere)**:
  rejected because it eliminates partition-level parallelism entirely.
