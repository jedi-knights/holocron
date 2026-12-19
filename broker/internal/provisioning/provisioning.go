// Package provisioning implements the broker's receiving side of
// the identity-platform-go portal fan-out defined by architecture
// ADR-0033 §2 and holocron's own portion in ADR-0006 §5.
//
// A customer visits login-ui, picks a bundle set that includes a
// holocron-broker-* tier, and login-ui's webhook fans out to this
// endpoint. The handler:
//
//  1. Resolves bundle_id → quota_profile ("holocron-broker-pro" →
//     "pro") so the broker's wire-path connection-authz knows how
//     much headroom to grant this tenant.
//  2. Inserts a broker_tenants row keyed on tenant_id, recording
//     the stripe_session_id for audit trail.
//  3. Returns the wire_endpoint the customer connects to, plus the
//     resolved quota_profile.
//
// OAuth-client minting is deferred — ADR-0006 §5 step 2 names a
// "mint-via-registry" variant, but the portal's typical path mints
// clients upstream (via identity-platform-go's client-registry-
// service) and passes the account claim into the JWT. For Phase 1
// the broker only records the tenant → bundle mapping; the response
// carries empty OAuth fields so the aggregator's omitempty handling
// passes them through without display.
//
// Idempotency is keyed on tenant_id (same shape as the cutline
// provision endpoint):
//   - Same tenant + same bundle → 200 OK, Created=false.
//   - Same tenant + different bundle → 409 Conflict (tier-change is
//     ADR-0033 Phase 3, not a silent accept here).
//   - No row → 201 Created.
package provisioning

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jedi-knights/go-logging/pkg/logging"
)

// ErrTenantNotFound is the sentinel TenantStore.GetByTenant returns
// when no row matches. The handler treats it as "fresh provisioning"
// rather than an error.
var ErrTenantNotFound = errors.New("provisioning: tenant not found")

// ErrBundleConflict is returned when the tenant already has a
// different bundle. Surfaces as 409 on the HTTP side so the operator
// sees the tier mismatch instead of a silent accept.
var ErrBundleConflict = errors.New("provisioning: tenant already has a different bundle")

// Tenant is the row shape persisted to broker_tenants. Mirrors the
// migration 0001 columns plus the stable fields callers need to
// compare / echo back.
type Tenant struct {
	TenantID        uuid.UUID
	BundleID        string
	QuotaProfile    string
	StripeSessionID string
	GraceUntil      *time.Time
	CanceledAt      *time.Time
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// TenantStore is the port behind broker_tenants reads and writes.
// GetByTenant returns ErrTenantNotFound on a row-not-found so the
// handler can branch cleanly without driver coupling.
type TenantStore interface {
	GetByTenant(ctx context.Context, tenantID uuid.UUID) (*Tenant, error)
	Insert(ctx context.Context, t Tenant) error
}

// Handler is the business logic for POST /internal/provision. HTTP
// wiring lives in http.go.
type Handler struct {
	store        TenantStore
	bundles      BundleCatalog
	wireEndpoint string
	logger       logging.Logger
	now          func() time.Time
}

// Config carries Handler dependencies. Store, WireEndpoint, and
// Logger are required; Bundles defaults to DefaultBundleCatalog and
// Now defaults to time.Now.
type Config struct {
	Store        TenantStore
	Bundles      BundleCatalog
	WireEndpoint string
	Logger       logging.Logger
	Now          func() time.Time
}

// BundleCatalog maps the portal's bundle_id strings to the broker's
// quota_profile string. The composition root wires this at startup
// — a new tier ships as a catalog-map entry plus the server-side
// quota-profile config, no new ADR.
type BundleCatalog map[string]string

// DefaultBundleCatalog is the shipped mapping. Matches the names
// ADR-0033 §5 and ADR-0006 §5 use.
func DefaultBundleCatalog() BundleCatalog {
	return BundleCatalog{
		"holocron-broker-starter": "starter",
		"holocron-broker-pro":     "pro",
	}
}

// New returns a Handler or an error on any missing required dep.
func New(cfg Config) (*Handler, error) {
	if cfg.Store == nil {
		return nil, errors.New("provisioning: Store is required")
	}
	if cfg.WireEndpoint == "" {
		return nil, errors.New("provisioning: WireEndpoint is required")
	}
	if cfg.Logger == nil {
		return nil, errors.New("provisioning: Logger is required")
	}
	bundles := cfg.Bundles
	if bundles == nil {
		bundles = DefaultBundleCatalog()
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Handler{
		store:        cfg.Store,
		bundles:      bundles,
		wireEndpoint: cfg.WireEndpoint,
		logger:       cfg.Logger,
		now:          now,
	}, nil
}

// Request is the parsed /internal/provision body per ADR-0006 §5.
// Email is accepted on the wire for symmetry with cutline but is
// not persisted — the broker does not currently need a per-tenant
// contact address.
type Request struct {
	TenantID        uuid.UUID
	BundleID        string
	StripeSessionID string
	Email           string
}

// Response is the handler's return shape. OAuth fields are empty on
// this Phase 1 path (see package doc); WireEndpoint + QuotaProfile
// are always populated.
type Response struct {
	TenantID      uuid.UUID
	WireEndpoint  string
	QuotaProfile  string
	OAuthClientID string
	Created       bool
}

// Provision is the business entry point. HTTP shape translation
// lives in http.go so the business logic stays net/http-independent
// and can be driven from a future admin CLI replaying a lost
// notification.
func (h *Handler) Provision(ctx context.Context, req Request) (*Response, error) {
	quotaProfile, err := h.resolveQuota(req)
	if err != nil {
		return nil, err
	}
	existing, err := h.store.GetByTenant(ctx, req.TenantID)
	switch {
	case err == nil:
		return h.idempotentReplay(existing, req, quotaProfile)
	case errors.Is(err, ErrTenantNotFound):
		return h.freshProvision(ctx, req, quotaProfile)
	default:
		return nil, fmt.Errorf("provisioning: lookup tenant: %w", err)
	}
}

// resolveQuota translates bundle_id → quota_profile and surfaces a
// BadRequest-shaped error on an unknown bundle. Split so Provision
// stays under the gocyclo cap and the mapping is unit-testable in
// isolation.
func (h *Handler) resolveQuota(req Request) (string, error) {
	profile, ok := h.bundles[req.BundleID]
	if !ok {
		return "", fmt.Errorf("provisioning: unknown bundle_id %q", req.BundleID)
	}
	return profile, nil
}

// idempotentReplay is the "tenant already exists" branch. Returns a
// 200-worthy Response when the existing row matches the requested
// bundle; returns ErrBundleConflict otherwise.
func (h *Handler) idempotentReplay(existing *Tenant, req Request, quotaProfile string) (*Response, error) {
	if existing.BundleID != req.BundleID {
		return nil, fmt.Errorf("%w: existing=%s requested=%s", ErrBundleConflict, existing.BundleID, req.BundleID)
	}
	return &Response{
		TenantID:     existing.TenantID,
		WireEndpoint: h.wireEndpoint,
		QuotaProfile: existing.QuotaProfile,
		Created:      false,
	}, nil
}

// freshProvision inserts a new broker_tenants row and returns the
// 201-worthy Response. Fresh rows never carry a grace window —
// subscription-event lifecycle handling (ADR-0006 §6) is a follow-
// up PR that mutates those columns.
func (h *Handler) freshProvision(ctx context.Context, req Request, quotaProfile string) (*Response, error) {
	now := h.now().UTC()
	tenant := Tenant{
		TenantID:        req.TenantID,
		BundleID:        req.BundleID,
		QuotaProfile:    quotaProfile,
		StripeSessionID: req.StripeSessionID,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	if err := h.store.Insert(ctx, tenant); err != nil {
		return nil, fmt.Errorf("provisioning: insert tenant: %w", err)
	}
	h.logger.InfoContext(ctx, "provisioning: tenant provisioned",
		"tenant_id", req.TenantID.String(),
		"bundle_id", req.BundleID,
		"quota_profile", quotaProfile,
		"stripe_session_id", req.StripeSessionID)
	return &Response{
		TenantID:     req.TenantID,
		WireEndpoint: h.wireEndpoint,
		QuotaProfile: quotaProfile,
		Created:      true,
	}, nil
}
