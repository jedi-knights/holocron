// Package tenantstatus enforces the subscription-state side of
// connection authz (architecture ADR-0006 §6). After the broker's
// handshake authenticates a Principal, the server queries this
// package to decide whether the tenant's subscription allows a new
// connection:
//
//   - canceled_at IS NOT NULL                → refuse StatusPaymentRequired
//   - grace_until IS NOT NULL AND < now()    → refuse StatusPaymentRequired
//   - otherwise                              → allow
//
// Existing connections are left alone — per ADR-0006 §6 "in-flight
// work drains cleanly" matches cutline's gateway 402 behavior.
//
// Operator-mode (empty account claim) bypasses the check entirely
// per ADR-0006 §1 — single-tenant / anonymous deployments do not
// have a broker_tenants row and should not be forced to.
//
// Packaged separately from `provisioning` and `subscriptionevent`
// so the read-side enforcement has a distinct test boundary from
// the write-side handlers that produce the rows it reads.
package tenantstatus

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// ErrCanceled is the sentinel returned when a tenant's canceled_at
// is set. The handshake path maps this to StatusPaymentRequired.
var ErrCanceled = errors.New("tenantstatus: tenant subscription canceled")

// ErrPastGrace is the sentinel returned when grace_until is set and
// has elapsed. The handshake path maps this to StatusPaymentRequired.
var ErrPastGrace = errors.New("tenantstatus: tenant subscription past grace")

// ErrUnknownTenant is the sentinel returned when no broker_tenants
// row exists for the tenant. Policy decision: today the broker
// REFUSES unknown-tenant connections when a Checker is wired,
// because the only path to a broker_tenants row is portal
// provisioning. A missing row means the portal never provisioned
// this tenant yet — admitting would break the "provision before
// use" invariant.
//
// Operator-path connections (empty Principal.Account) never reach
// this error — the handshake path short-circuits before the lookup.
var ErrUnknownTenant = errors.New("tenantstatus: no broker_tenants row for tenant")

// Checker is the port behind the broker's post-handshake status
// gate. Implementations return nil to admit, or one of the sentinel
// errors above to refuse.
type Checker interface {
	// CheckAllowed reports whether tenantID may open a new
	// connection. Returns nil on allow; a wrapped sentinel error on
	// refuse so callers can branch on errors.Is.
	//
	// `now` is passed explicitly so tests can drive the grace-boundary
	// edge without depending on real wall-clock time; production
	// callers pass time.Now().UTC().
	CheckAllowed(ctx context.Context, tenantID uuid.UUID, now time.Time) error
}

// ParseTenantID turns the Principal.Account string into a UUID.
// Returns a wrapped error with ErrUnknownTenant when the account
// claim is not a valid UUID — lets the handshake path treat a
// malformed JWT the same as a missing tenant row (both are "we
// cannot authorize this subscription state").
func ParseTenantID(account string) (uuid.UUID, error) {
	id, err := uuid.Parse(account)
	if err != nil {
		return uuid.Nil, fmt.Errorf("%w: account claim %q is not a valid UUID", ErrUnknownTenant, account)
	}
	return id, nil
}
