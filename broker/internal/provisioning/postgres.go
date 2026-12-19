// postgres.go is the production TenantStore + the inline migration
// helper. The broker runs no external migration tool today, so the
// Migrate call is invoked once at composition-root startup. The SQL
// is copied from migrations/0001_broker_tenants.sql — the file
// exists as the canonical artifact (for future tooling and for
// operator documentation), this code runs it on empty databases.
package provisioning

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresTenantStore is the production TenantStore backed by the
// broker_tenants table from migration 0001.
type PostgresTenantStore struct {
	pool *pgxpool.Pool
}

// NewPostgresTenantStore binds a store to pool. A nil pool panics —
// mis-composition should fail at startup, not on the first request.
func NewPostgresTenantStore(pool *pgxpool.Pool) *PostgresTenantStore {
	if pool == nil {
		panic("provisioning: NewPostgresTenantStore called with nil pool")
	}
	return &PostgresTenantStore{pool: pool}
}

// Migrate runs the schema migration inline. The SQL mirrors
// broker/migrations/0001_broker_tenants.sql; keeping both lets
// operators who run a dedicated migration tool (goose) use the file
// while composition-root-only deployments (Fly) still land the
// schema at process start.
//
// Idempotent — the CREATE TABLE IF NOT EXISTS + CREATE UNIQUE INDEX
// IF NOT EXISTS both no-op on a already-migrated database.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return errors.New("provisioning: Migrate called with nil pool")
	}
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS broker_tenants (
			tenant_id          UUID         PRIMARY KEY,
			bundle_id          TEXT         NOT NULL,
			quota_profile      TEXT         NOT NULL,
			stripe_session_id  TEXT,
			grace_until        TIMESTAMPTZ,
			canceled_at        TIMESTAMPTZ,
			created_at         TIMESTAMPTZ  NOT NULL DEFAULT now(),
			updated_at         TIMESTAMPTZ  NOT NULL DEFAULT now()
		)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS broker_tenants_stripe_session_idx
			ON broker_tenants (stripe_session_id)
			WHERE stripe_session_id IS NOT NULL`,
	}
	for _, stmt := range stmts {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("provisioning: migrate broker_tenants: %w", err)
		}
	}
	return nil
}

// GetByTenant satisfies TenantStore.GetByTenant.
func (s *PostgresTenantStore) GetByTenant(ctx context.Context, tenantID uuid.UUID) (*Tenant, error) {
	const q = `
		SELECT tenant_id, bundle_id, quota_profile,
		       COALESCE(stripe_session_id, ''),
		       grace_until, canceled_at, created_at, updated_at
		FROM broker_tenants
		WHERE tenant_id = $1
	`
	row := s.pool.QueryRow(ctx, q, tenantID)
	var t Tenant
	var graceUntil, canceledAt *time.Time
	err := row.Scan(
		&t.TenantID,
		&t.BundleID,
		&t.QuotaProfile,
		&t.StripeSessionID,
		&graceUntil,
		&canceledAt,
		&t.CreatedAt,
		&t.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrTenantNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("provisioning: query tenant: %w", err)
	}
	t.GraceUntil = graceUntil
	t.CanceledAt = canceledAt
	return &t, nil
}

// Insert satisfies TenantStore.Insert. Writes the fresh-provisioning
// shape only — grace_until / canceled_at stay NULL until the
// subscription-event handler lands in a follow-up PR.
func (s *PostgresTenantStore) Insert(ctx context.Context, t Tenant) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO broker_tenants
			(tenant_id, bundle_id, quota_profile, stripe_session_id, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`,
		t.TenantID,
		t.BundleID,
		t.QuotaProfile,
		nilIfEmpty(t.StripeSessionID),
		t.CreatedAt,
		t.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("provisioning: insert tenant: %w", err)
	}
	return nil
}

// nilIfEmpty maps "" → SQL NULL. Keeps the partial-unique index on
// stripe_session_id happy: two tenants without a session id can
// coexist, but two tenants with the same session id cannot.
func nilIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
