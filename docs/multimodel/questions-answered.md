# Multi-model design questions — answers of record

Companion to [`architecture.md`](architecture.md). These are the
maintainer's answers to the eight open questions at the end of that
document. All twelve ADRs under [`decisions/`](decisions/) are flipped
from **Proposed** to **Accepted (2026-12-06)** on the strength of
these answers.

**Date:** 2026-12-06
**Decider:** maintainer (user)
**Shape:** maintainer accepted the recommendations in full. Verbatim
Q&A is kept here so future contributors can audit the reasoning.

---

## Q1 — Scope: pivot of Holocron or separate project?

**Answer:** **Pivot** (deferred until Milestone 1 ships).

- The multi-model shape extends the existing "NATS JetStream alternative"
  framing — NATS + JetStream is literally a durable log + ephemeral
  pub/sub layered broker, so adding queue + pub/sub moves toward the
  sharp framing, not away from it.
- Code stays additive: queue + pub/sub land as new packages under
  `broker/internal/`; the existing log tier is untouched.
- `README.md` + `docs/comparison.md` rewrites hold until Milestone 1
  ships cleanly. If M1 doesn't land, the existing log-only positioning
  stays intact and no damage is done.

## Q2 — Language: Go 1.23+?

**Answer:** **Confirmed Go.**

- Existing code, best-in-class `hashicorp/raft`, `-race` detector for
  the concurrency bugs that bite brokers, trivial single-binary
  distribution, measured throughput that beats Redpanda (Seastar/C++)
  at the sizes we care about.
- Honest caveat: sub-microsecond p99.9 territory (HFT) would want Rust
  or C++. Not Holocron's audience.

## Q3 — Licensing

**Answer:** **Dual-license MIT + Apache 2.0** (same model Rust uses).

- Keeps current MIT; adds Apache 2.0's patent grant for enterprise
  procurement.
- Dual lets downstream pick whichever applies to their project.
- Explicit no to SSPL / BUSL / Confluent Community License — those are
  defenses against hyperscaler resale of a commercial service; Holocron
  is pre-commercial.

## Q4 — Wire protocol priority order

**Answer:** Native v12 → **STOMP 1.2** → HTTP/WS → **MQTT 5.0** →
(AMQP 0-9-1 later, no AMQP 1.0, no Kafka wire).

- Reordered STOMP ahead of MQTT. STOMP ships in a week (trivial text
  protocol), unblocks every scripting-language client, and produces real
  user feedback that informs how MQTT lands.
- MQTT 5.0 is a month-plus project — doing it first is a big bet
  without data.
- Non-goal remains: Kafka wire-protocol compat. AMQP 1.0 also stays out.

## Q5 — Option C disposition

**Answer:** **Accepted.** The tiered architecture — durable tier
(partitioned log + queue overlay) + ephemeral tier (in-memory subject
router) sharing one auth/routing/session/wire plane — is the
recommended design. All 12 ADRs flipped to **Accepted**.

## Q6 — Wire v11 compatibility during v12 rollout

**Answer:** **Keep v11 clients working via handshake negotiation.**

- Cost is trivial: v12 adds new opcodes; v11 opcodes stay numbered where
  they are; handshake already negotiates version.
- Goodwill is real: `holocron-python` sibling repo + any Go SDK users
  keep working without a client rewrite.
- `CLAUDE.md` permits either path for pre-v1.0 embed/CLI surfaces; the
  decision is to maintain client-level discipline even in alpha. The
  wire-v1 freeze means any new opcodes go into a v12 handshake rather
  than silently recycling v11 byte values.
- Deprecation plan: after Milestones 1-3 prove v12, deprecate v11 with
  one minor-release warning + one with removal.

## Q7 — First production user profile

**Answer:** **Default — "Go monorepo replacing RabbitMQ for dev-tool +
mid-scale production."** This is the profile that matches Holocron's
existing shape (Go-native, single-binary, Kafka-shaped log). Implies:
queue + log dominant, STOMP ahead of MQTT (consistent with Q4), MQTT
lands later as production-grade.

Open to override if a specific use case emerges that reshapes priority.

## Q8 — Deadline for Milestone 1

**Answer:** No fixed calendar deadline. Engineering estimate: **2-3
weeks of focused work** for one maintainer with Claude Code assist.
Milestones 1 + 2 + 5 (queue + pub/sub + STOMP) = **5-7 focused weeks**
for a credible three-model demo slice. MQTT (M4) stays second-wave.

---

## Immediate next action

Milestone 1 implementation begins. Scope locked to
[`roadmap.md#milestone-1`](roadmap.md#milestone-1---queue-model-on-the-existing-durable-tier):
queue semantics as an overlay on the existing log, TDD-driven,
behind a feature-flagged new `broker/internal/queue` package. No
pub/sub, no MQTT/STOMP/AMQP wire, no queue replication.
