-- 0001_broker_tenants.sql — holocron broker's first customer-state
-- table, defined in architecture/docs/adr/0006-holocron-audit-and-
-- portfolio-billing.md §7.
--
-- The broker's wire path reads this row at connection-authz time to
-- resolve the account's quota profile and grace status. Pre-ADR-0006
-- the broker trusted the JWT issuer unconditionally; a customer's
-- bundle (holocron-broker-starter / pro) was not knowable from the
-- token alone.
--
-- `tenant_id` is NOT NULL from day one — unlike cutline's billing.customers
-- which carries a transition-window nullable column (ADR-0005 §4). Holocron
-- has no pre-portal customers, so no backfill phase.
--
-- `stripe_session_id` is the portal's provisioning idempotency key. The
-- partial unique index catches a crossed-wire replay that reuses the same
-- session id for two different tenants without blocking the legitimate
-- "tenant without a session yet" state a future direct-admin path might
-- create.

-- +goose Up
CREATE TABLE IF NOT EXISTS broker_tenants (
    tenant_id          UUID         PRIMARY KEY,
    bundle_id          TEXT         NOT NULL,
    quota_profile      TEXT         NOT NULL,
    stripe_session_id  TEXT,
    grace_until        TIMESTAMPTZ,
    canceled_at        TIMESTAMPTZ,
    created_at         TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS broker_tenants_stripe_session_idx
    ON broker_tenants (stripe_session_id)
    WHERE stripe_session_id IS NOT NULL;

-- +goose Down
DROP INDEX IF EXISTS broker_tenants_stripe_session_idx;
DROP TABLE IF EXISTS broker_tenants;
