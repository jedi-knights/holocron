# ADR-0001 — Tiered architecture with a shared plane

- **Status**: Accepted (2026-12-06)
- **Date**: 2026-12-06
- **Deciders**: (user)

## Context

The multi-model broker needs to serve three models (queue, log, pub/sub)
through one product. The central design question is whether to unify them
behind one storage primitive (log), run three separate engines, or layer
two tiers.

## Decision

Adopt **Option C** from [`architecture.md`](../architecture.md#options-compared):
a **durable tier** (partitioned log + queue overlay) and an **ephemeral
tier** (in-memory subject router), both fronted by a shared plane
covering auth, routing, sessions, flow control, and observability.

## Consequences

**Positive**:
- Pub/sub pays pub/sub costs (RAM only); log/queue pays log costs (disk).
  No write amplification from ephemeral traffic.
- Minimal new engine complexity: only the ephemeral router is new; the
  queue tier is a per-message-state overlay on the existing log.
- Matches dominant prior art (NATS + JetStream). Holocron's advantage is
  not the shape — it's that the durable tier has real per-partition
  ordering where JetStream has publisher-side subject hashing.
- Each tier can evolve replication independently.

**Negative**:
- Two engines to maintain and reason about, not one.
- Cross-tier semantics (e.g. "promote QoS 0 subscription to QoS 1") require
  careful boundary definition.
- Ephemeral tier gets no durability by design — a surprising property for
  users coming from Kafka's "everything is durable."

## Alternatives considered

- **Option A — Durable log as single primitive**: rejected because
  ephemeral pub/sub would pay disk cost per message; retention and ack
  semantics clash on the same storage.
- **Option B — Three separate engines**: rejected because it triples the
  durability, replication, retention, and recovery surfaces.
