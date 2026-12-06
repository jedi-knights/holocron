# ADR-0007 — Binary native wire primary; CBOR optional for admin

- **Status**: Accepted (2026-12-06)
- **Date**: 2026-12-06

## Context

Holocron's native wire is a hand-rolled binary protocol (length-prefixed
framing, per-opcode schemas). Admin HTTP currently uses JSON.

RFC 8949 (CBOR) offers a self-describing binary alternative to JSON —
more compact, faster to parse, schema-less. Attractive for bandwidth-
constrained edge deployments or embedded clients.

## Decision

- **Keep the native binary wire** (v11 extended to v12) as the primary
  high-throughput path. Unchanged shape; new opcodes for
  queue + pub/sub.
- **Keep JSON as the default admin HTTP encoding.** Universal, debuggable
  with `curl | jq`, no extra dependency.
- **Add CBOR as an opt-in admin encoding** via the HTTP `Accept` header
  (`application/cbor`) and request `Content-Type`. Dual-encoding; same
  endpoints, different serialization.
- **Do not change the on-disk segment format.** Holocron's existing
  segment format is fine; introducing CBOR there would force a
  migration without clear benefit.

## Consequences

**Positive**:
- Hot path stays on the binary wire (as measured — see
  `docs/bench/vs-redpanda.md`).
- Admin stays debuggable by default; edge deployments can opt into
  CBOR compactness.
- One-file change to add CBOR support (HTTP middleware dispatch).

**Negative**:
- Two admin encodings to test. Mitigation: a single codec interface
  behind the HTTP handler; the dispatch is trivial.

## Alternatives considered

- **All CBOR, no JSON**: rejected on debuggability grounds.
- **CBOR for on-disk segments**: rejected as a storage rewrite with no
  measured benefit.
- **Protobuf for admin**: rejected because protobuf's schema-upgrade
  story doesn't align with Holocron's "no backwards compat pre-tagged-
  release" posture.
