# ADR-0001: Holocron accepts externally-owned Stripe subscriptions

- **Status:** Accepted
- **Date:** 2026-12-19
- **Scope:** First holocron ADR. Receives the fan-out contract from
  identity-platform-go ADR-0033 (federated-provisioning portal) and
  the schema contract from identity-platform-go ADR-0034 (tenant
  identity root). Design detail lives in the portfolio-level ADR at
  [`architecture/docs/adr/0006-holocron-audit-and-portfolio-billing.md`][portfolio]
  — this repo-local ADR records the implementation deltas.

## Decision

Holocron accepts an externally-owned Stripe Subscription via a
portal-facing endpoint. The portal (`login-ui`) opens the Stripe
Checkout Session, delivers the webhook to itself, and fans out
`POST /internal/provision` to the broker's private listener. The
broker records the tenant → bundle mapping in a new
`broker_tenants` row and returns the wire endpoint + resolved
quota profile.

This builds on the audit emission that landed separately — the
broker's wire path already emits ADR-0018 events for topic
lifecycle and per-window message volumes. This endpoint adds the
customer-state surface the portal needs to onboard a tenant.

## Implementation in this PR

| Change | File |
|---|---|
| Migration — `broker_tenants` table (ADR-0006 §7) | [`broker/migrations/0001_broker_tenants.sql`](../../broker/migrations/0001_broker_tenants.sql) |
| Business logic + HTTP wrapper + Postgres store | `broker/internal/provisioning/` |
| Private listener on configurable port (default `:9095`) | [`broker/cmd/holocrond/main.go`](../../broker/cmd/holocrond/main.go) |

Env config:

| Env | Purpose |
|---|---|
| `HOLOCRON_PROVISIONING_LISTEN` | TCP address for the endpoint; empty disables. Conventional value `:9095` (inside Fly's 6PN). |
| `HOLOCRON_PROVISIONING_WIRE_ENDPOINT` | Public wire endpoint returned in the response (e.g. `jk-holocron.fly.dev:9092`). Required when the listener is on. |
| `HOLOCRON_AUDIT_DSN` | Reused — the same Postgres pool backs `audit_events` and `broker_tenants`. Required when the provisioning listener is on. |

The handler is deliberately unauthenticated at the business-logic
boundary; the composition root is expected to wrap it in a JWT
middleware (`scope: portal:provision`) before the public deploy.
Follow-up PR adds that middleware; until then, the listener runs
on 6PN only and relies on Fly's network boundary.

## Idempotency contract

Keyed on `tenant_id`. Behavior mirrors cutline's provision endpoint
(ADR-0005 §2):

- No existing row → `201 Created` with `wire_endpoint` and
  `quota_profile`.
- Existing row with the same `bundle_id` → `200 OK` with the same
  shape, `created: false`.
- Existing row with a different `bundle_id` → `409 Conflict`
  (`error: "bundle_conflict"`). Tier-change through the portal is
  Phase 3 (ADR-0033); silent accept would hide a bundle-selection
  bug upstream.

The ADR-0033 aggregator's retry loop depends on this shape. A
failed fan-out followed by a successful replay converges on the
existing `broker_tenants` row rather than inserting a duplicate.

## What is deferred

- **OAuth client minting on the broker side.** ADR-0006 §5 step 2
  names a "mint-via-registry" variant; the portal's typical path
  mints clients upstream and stamps the `account` claim into the
  JWT. The response's OAuth fields stay empty (`omitempty`) today.
- **JWT middleware for `scope: portal:provision`** — the listener
  relies on Fly 6PN today; a follow-up adds the scope-check wrapper
  when a public listener lands.
- **`POST /internal/subscription_event`** (ADR-0006 §6) — the
  endpoint that drives grace / cancel via `broker_tenants.grace_until`
  and `.canceled_at`. Login-ui's forwarder adapter already exists;
  the broker-side handler is the next PR.
- **Wire-path integration of `broker_tenants`.** The broker's
  connection-authz doesn't yet query `broker_tenants` for quota
  profile or grace status — the row lands, but the wire path
  enforces off the existing per-account quota map today. The cutover
  that teaches the wire path to read `broker_tenants` is the PR
  after the subscription-event handler.

## Consequences

**Enabled:**

- A customer can buy a bundle set that includes holocron alongside
  OAuth / MCP / Cutline through one Stripe Checkout, one invoice.
- The broker keeps its existing JWT-based account model; this ADR
  only adds a customer-state join table, not a new auth stack.

**Costs:**

- The broker runs a second Postgres table (`broker_tenants`). Same
  pool as `audit_events`; the per-process connection count stays
  bounded by `pgxpool` defaults.
- A dedicated listener on `:9095` adds Fly-side plumbing (private
  network, internal DNS). Documented in the holocron operator
  guide.

## References

- Portfolio ADR: [`architecture/docs/adr/0006-holocron-audit-and-portfolio-billing.md`][portfolio]
- Portal fan-out contract: identity-platform-go ADR-0033
- Tenant identity root: identity-platform-go ADR-0034
- Cutline equivalent: [cutline/docs/adr/0001](../../../cutline/docs/adr/0001-accept-externally-owned-stripe-subscription.md)

[portfolio]: ../../../architecture/docs/adr/0006-holocron-audit-and-portfolio-billing.md
