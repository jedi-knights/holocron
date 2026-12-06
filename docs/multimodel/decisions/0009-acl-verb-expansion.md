# ADR-0009 — ACL verb expansion for queue + pub/sub

- **Status**: Accepted (2026-12-06)
- **Date**: 2026-12-06

## Context

Holocron's current ACL model (see `docs/authorization.md`) defines three
verbs: `produce`, `consume`, `admin`. These map cleanly to log topics
but under-specify the queue and pub/sub models.

## Decision

Expand the verb set to five:

| Verb | Covers | Model |
|---|---|---|
| `produce` | Publish to any topic. | All three. |
| `consume` | Read log records; subscribe to pub/sub. | Log + pub/sub. |
| `queue:consume` | Pull + ack + nack messages from a queue. | Queue. |
| `queue:manage` | Create/configure queues and bindings. | Queue. |
| `admin` | Everything else — ACLs, topics, cluster ops. | All. |

Rationale for splitting `queue:consume` from `consume`:
- Queue operations have side effects (ack, nack, visibility timeout
  state) that log reads do not.
- Users who want to grant read-only log access + no queue access need a
  verb that doesn't conflate them.

## Consequences

**Positive**:
- Clean principle-of-least-privilege for each model.
- Scoped tokens can grant log-read-only access without unintentionally
  granting queue-consume (which mutates ack state).

**Negative**:
- Existing JWTs with `consume` scope need migration guidance — do they
  grant queue:consume or not? Proposed default: no, existing `consume`
  scope grants only log + pub/sub subscribe. Operators must explicitly
  add `queue:consume` when they want queue access.

## Alternatives considered

- **Keep three verbs; infer queue access from `consume`**: rejected
  because of the side-effect concern above.
- **Add seven verbs (split pub/sub too)**: rejected as premature
  until a concrete least-privilege use case for split pub/sub appears.
