// postgres.go is the production Checker. Reads
// broker_tenants.{grace_until, canceled_at} per tenant id and
// returns the matching sentinel error on refuse.
package tenantstatus

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresChecker is the production Checker.
type PostgresChecker struct {
	pool *pgxpool.Pool
}

// NewPostgresChecker binds a Checker to pool. Nil pool panics.
func NewPostgresChecker(pool *pgxpool.Pool) *PostgresChecker {
	if pool == nil {
		panic("tenantstatus: NewPostgresChecker called with nil pool")
	}
	return &PostgresChecker{pool: pool}
}

// CheckAllowed satisfies Checker.CheckAllowed. One SELECT per
// handshake. Latency of a pgxpool query against the local Postgres
// is sub-millisecond; handshakes are rare, so a cache is not worth
// the invalidation complexity for Phase 1.
//
// A future PR can add a short-TTL cache if `handshake_duration_p99`
// shows the lookup dominating — the Checker port is small enough to
// wrap trivially.
func (c *PostgresChecker) CheckAllowed(ctx context.Context, tenantID uuid.UUID, now time.Time) error {
	var (
		graceUntil *time.Time
		canceledAt *time.Time
	)
	err := c.pool.QueryRow(ctx, `
		SELECT grace_until, canceled_at
		FROM broker_tenants
		WHERE tenant_id = $1
	`, tenantID).Scan(&graceUntil, &canceledAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: %s", ErrUnknownTenant, tenantID)
	}
	if err != nil {
		return fmt.Errorf("tenantstatus: query tenant %s: %w", tenantID, err)
	}
	if canceledAt != nil {
		return fmt.Errorf("%w: %s", ErrCanceled, tenantID)
	}
	if graceUntil != nil && !graceUntil.After(now) {
		return fmt.Errorf("%w: %s", ErrPastGrace, tenantID)
	}
	return nil
}
