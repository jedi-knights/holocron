// postgres.go is the production TenantLifecycleUpdater backed by
// the broker_tenants table from migration 0001. Shape mirrors
// cutline's subscriptionevent/postgres.go so operator logs line up
// across the two backends.
package subscriptionevent

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresTenantLifecycleUpdater is the production updater.
type PostgresTenantLifecycleUpdater struct {
	pool *pgxpool.Pool
}

// NewPostgresTenantLifecycleUpdater binds the updater to pool. A
// nil pool panics — composition errors should fail at startup.
func NewPostgresTenantLifecycleUpdater(pool *pgxpool.Pool) *PostgresTenantLifecycleUpdater {
	if pool == nil {
		panic("subscriptionevent: NewPostgresTenantLifecycleUpdater called with nil pool")
	}
	return &PostgresTenantLifecycleUpdater{pool: pool}
}

// MarkActive clears both grace_until and canceled_at on the tenant
// row. Idempotent — a replay re-clears already-NULL columns at
// zero semantic cost.
func (u *PostgresTenantLifecycleUpdater) MarkActive(ctx context.Context, tenantID uuid.UUID) error {
	tag, err := u.pool.Exec(ctx, `
		UPDATE broker_tenants
		   SET grace_until = NULL,
		       canceled_at = NULL,
		       updated_at  = now()
		 WHERE tenant_id = $1
	`, tenantID)
	if err != nil {
		return fmt.Errorf("subscriptionevent: mark active %s: %w", tenantID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrTenantNotFound, tenantID)
	}
	return nil
}

// StartGracePeriod sets grace_until IF the current value IS NULL.
// Preserves an earlier failure's deadline so a repeated
// payment_failed does not keep pushing the clock forward. The
// separate exists-check + conditional UPDATE lets us tell "no
// tenant" apart from "already in grace" in operator logs.
func (u *PostgresTenantLifecycleUpdater) StartGracePeriod(ctx context.Context, tenantID uuid.UUID, graceUntil time.Time) error {
	tx, err := u.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("subscriptionevent: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() //nolint:errcheck // rollback-on-success is harmless.

	var exists bool
	if err := tx.QueryRow(ctx, `
		SELECT TRUE FROM broker_tenants WHERE tenant_id = $1
	`, tenantID).Scan(&exists); err != nil {
		return fmt.Errorf("%w: %s", ErrTenantNotFound, tenantID)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE broker_tenants
		   SET grace_until = $2,
		       updated_at  = now()
		 WHERE tenant_id   = $1
		   AND grace_until IS NULL
	`, tenantID, graceUntil); err != nil {
		return fmt.Errorf("subscriptionevent: start grace period %s: %w", tenantID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("subscriptionevent: commit grace: %w", err)
	}
	return nil
}

// Cancel sets canceled_at UNCONDITIONALLY. Terminal.
func (u *PostgresTenantLifecycleUpdater) Cancel(ctx context.Context, tenantID uuid.UUID, canceledAt time.Time) error {
	tag, err := u.pool.Exec(ctx, `
		UPDATE broker_tenants
		   SET canceled_at = $2,
		       updated_at  = now()
		 WHERE tenant_id = $1
	`, tenantID, canceledAt)
	if err != nil {
		return fmt.Errorf("subscriptionevent: cancel %s: %w", tenantID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrTenantNotFound, tenantID)
	}
	return nil
}
