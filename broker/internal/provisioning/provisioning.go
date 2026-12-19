// Package provisioning implements the receiving side of the portal
// fan-out contract (architecture/docs/adr/0006-holocron-audit-and-
// portfolio-billing.md and identity-platform-go ADR-0033) for the
// Holocron broker.
//
// Shape: a login-ui-originated Stripe Checkout completes → login-ui
// POSTs /internal/provision on this broker with the (tenant_id,
// bundle_id, stripe_session_id, email) triple → the handler mints a
// broker-scoped OAuth client via identity-platform-go's
// client-registry-service, records the tenant in the TenantStore
// keyed on stripe_session_id for idempotency, and returns the
// credentials + wire endpoint to login-ui.
//
// This PR lands the application layer, the in-memory TenantStore,
// and the HTTP handler. A follow-up PR adds the Postgres adapter +
// migration specified in ADR-0006 §7 once the broker grows a
// Postgres dependency; in-memory is the Phase-1-interim stance —
// state is reconstructable from identity-platform-go + the JWT
// claim on first connection, so a broker restart loses only the
// grace-window state (not the identity).
//
// This package does not host the audit emission or the
// /internal/subscription_event endpoint; both ship in a separate PR
// per ADR-0006 §3 and §6. The /internal/provision endpoint on its
// own is enough to unblock the portal Phase 1 fan-out.
package provisioning

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Registrar is the port into identity-platform-go's client-registry-
// service. The default production adapter lives in
// broker/internal/registrarclient (follow-up PR); tests use a fake.
type Registrar interface {
	CreateClient(ctx context.Context, req CreateClientRequest) (*CreateClientResponse, error)
}

// CreateClientRequest is the shape identity-platform-go's
// client-registry-service's dynamic-registration endpoint accepts.
// Mirrored here rather than imported so the broker does not take a
// direct dependency on identity-platform-go's Go module — the two
// repos stay separable.
type CreateClientRequest struct {
	Name     string
	Account  string // becomes the token's account claim (= tenant_id string)
	Scopes   []string
	Audience string
}

// CreateClientResponse is the response from client-registry-service.
// ClientSecret is shown exactly once per ADR-0013; the handler
// forwards it to login-ui, which forwards it to the customer.
type CreateClientResponse struct {
	ClientID     string
	ClientSecret string
}

// TenantStore persists the per-tenant provisioning record. Keyed
// primarily on stripe_session_id (the idempotency natural key) and
// secondarily on tenant_id (the broker's connect-authz lookup target
// once 402 enforcement lands). ErrNotFound is returned when no row
// matches.
type TenantStore interface {
	// Upsert writes a fresh provisioning record. The stripe_session_id
	// MUST be unique — this method is only called after a successful
	// FindByStripeSessionID -> ErrNotFound probe. Implementations
	// still enforce uniqueness as a correctness invariant (e.g. the
	// Postgres partial-unique index in the future adapter).
	Upsert(ctx context.Context, rec Record) error

	// FindByStripeSessionID returns the record keyed on
	// stripe_session_id, or ErrNotFound. The provisioning handler's
	// first act on every request is this probe — a replayed portal
	// call converges on the existing record without minting a second
	// OAuth client.
	FindByStripeSessionID(ctx context.Context, stripeSessionID string) (*Record, error)
}

// ErrNotFound is returned by TenantStore.FindByStripeSessionID when
// no row matches the given stripe_session_id. The handler branches
// on this to distinguish fresh provisioning from idempotent replay.
var ErrNotFound = errors.New("tenant record not found")

// Record is the shape the TenantStore persists. Not the broker's
// account state — the broker still trusts the JWT claim for every
// request — but a mirror that /internal/subscription_event can
// update with grace / cancellation state in a follow-up PR (ADR-0006
// §6), and that the handler reads for idempotency.
type Record struct {
	TenantID        string // entitlements-service.accounts.id (ADR-0034)
	BundleID        string // the portal-side bundle code
	QuotaProfile    string // resolved from BundleID via BundleQuotaMap
	StripeSessionID string // idempotency key
	OAuthClientID   string // minted via Registrar; stored for operator lookups
	Email           string // for 402 notifications in a later ADR
	ProvisionedAt   time.Time
}

// Request is the JSON shape POST /internal/provision carries. Four
// required fields mirroring ADR-0006 §5.
type Request struct {
	TenantID        string
	BundleID        string
	StripeSessionID string
	Email           string
}

// Response is the shape handed back to login-ui on success.
// OAuthClientSecretCleartext is empty on the idempotent-replay path
// because the secret is shown exactly once per ADR-0013; login-ui
// stores the first response on its side of the fan-out.
type Response struct {
	TenantID                   string
	OAuthClientID              string
	OAuthClientSecretCleartext string
	WireEndpoint               string
	QuotaProfile               string
	Created                    bool // false on an idempotent replay
}

// BundleQuotaMap resolves a portal bundle code to a holocron quota
// profile. The profile name is opaque here; the broker's
// connect-authz path (follow-up PR) looks it up against a
// config-file-driven limits table.
type BundleQuotaMap map[string]string

// Resolve returns the quota profile for bundleID or ok=false when the
// bundle is unknown.
func (m BundleQuotaMap) Resolve(bundleID string) (string, bool) {
	q, ok := m[bundleID]
	return q, ok
}

// DefaultBundleQuotaMap maps the bundle codes login-ui ships today to
// cutline-shaped quota profile names ("starter" / "pro"). Deployment
// composition can override via Config.BundleQuota.
var DefaultBundleQuotaMap = BundleQuotaMap{
	"holocron-broker-starter": "starter",
	"holocron-broker-pro":     "pro",
}

// Service composes the ports that implement POST /internal/provision.
// Zero value is not useful; construct via New.
type Service struct {
	registrar    Registrar
	tenants      TenantStore
	bundleQuota  func(bundleID string) (string, bool)
	wireEndpoint string
	audience     string
	now          func() time.Time
}

// Config carries dependencies. Registrar, Tenants, and WireEndpoint
// are required; Audience defaults to the broker's wire endpoint when
// empty. Now defaults to time.Now when nil. BundleQuota defaults to
// DefaultBundleQuotaMap's Resolve when nil.
type Config struct {
	Registrar    Registrar
	Tenants      TenantStore
	WireEndpoint string // returned to login-ui so the customer knows where to connect
	Audience     string // the aud claim minted onto the broker-scoped OAuth client
	BundleQuota  func(bundleID string) (string, bool)
	Now          func() time.Time
}

// New returns a Service with every required dependency wired.
// Returns an error (never panics) so a mis-composed container
// surfaces at startup rather than at the first request.
func New(cfg Config) (*Service, error) {
	if cfg.Registrar == nil {
		return nil, errors.New("provisioning: Registrar is required")
	}
	if cfg.Tenants == nil {
		return nil, errors.New("provisioning: Tenants is required")
	}
	if cfg.WireEndpoint == "" {
		return nil, errors.New("provisioning: WireEndpoint is required")
	}
	audience := cfg.Audience
	if audience == "" {
		audience = cfg.WireEndpoint
	}
	bq := cfg.BundleQuota
	if bq == nil {
		bq = DefaultBundleQuotaMap.Resolve
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Service{
		registrar:    cfg.Registrar,
		tenants:      cfg.Tenants,
		wireEndpoint: cfg.WireEndpoint,
		audience:     audience,
		bundleQuota:  bq,
		now:          now,
	}, nil
}

// Provision is the end-to-end call: idempotency probe → mint OAuth
// client (account claim = tenant_id) → record tenant state. A replay
// with the same stripe_session_id short-circuits at the probe and
// returns the existing record's identifiers without the one-time
// secret.
func (s *Service) Provision(ctx context.Context, req Request) (*Response, error) {
	if err := validate(req); err != nil {
		return nil, err
	}
	// Idempotency probe.
	if existing, err := s.tenants.FindByStripeSessionID(ctx, req.StripeSessionID); err == nil {
		return &Response{
			TenantID:      existing.TenantID,
			OAuthClientID: existing.OAuthClientID,
			WireEndpoint:  s.wireEndpoint,
			QuotaProfile:  existing.QuotaProfile,
			Created:       false,
		}, nil
	} else if !errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("provision idempotency probe: %w", err)
	}
	quota, ok := s.bundleQuota(req.BundleID)
	if !ok {
		return nil, &BadRequestError{Message: "unknown bundle_id: " + req.BundleID}
	}
	// Mint the broker-scoped OAuth client. The account claim is the
	// tenant_id string per ADR-0006 §1 — no mapping table, no
	// translation. Broker-scope ("broker:publish broker:consume
	// broker:admin") is coarse for Phase 1; a finer scope split
	// (per-topic ACLs) remains a follow-up.
	clientResp, err := s.registrar.CreateClient(ctx, CreateClientRequest{
		Name:     req.Email,
		Account:  req.TenantID,
		Scopes:   brokerScopesFor(quota),
		Audience: s.audience,
	})
	if err != nil {
		return nil, fmt.Errorf("mint broker-scoped oauth client: %w", err)
	}
	rec := Record{
		TenantID:        req.TenantID,
		BundleID:        req.BundleID,
		QuotaProfile:    quota,
		StripeSessionID: req.StripeSessionID,
		OAuthClientID:   clientResp.ClientID,
		Email:           req.Email,
		ProvisionedAt:   s.now().UTC(),
	}
	if err := s.tenants.Upsert(ctx, rec); err != nil {
		return nil, fmt.Errorf("write tenant record: %w", err)
	}
	return &Response{
		TenantID:                   req.TenantID,
		OAuthClientID:              clientResp.ClientID,
		OAuthClientSecretCleartext: clientResp.ClientSecret,
		WireEndpoint:               s.wireEndpoint,
		QuotaProfile:               quota,
		Created:                    true,
	}, nil
}

// brokerScopesFor returns the OAuth scopes the broker-scoped client
// receives. The quota profile is the shape of the plan, not an axis
// of scope granularity; the scope set is fixed for now. A future
// product that gates "publish-only" vs "consume-only" bundles returns
// a scope-set here that varies by quota.
func brokerScopesFor(_ string) []string {
	return []string{"broker:publish", "broker:consume", "broker:admin"}
}

// BadRequestError is returned by Provision when an input is invalid.
// The HTTP handler maps it to 400. A typed error (instead of a
// sentinel) carries the specific message to login-ui without string
// matching.
type BadRequestError struct {
	Message string
}

// Error satisfies the error interface.
func (e *BadRequestError) Error() string { return e.Message }

func validate(req Request) error {
	if req.TenantID == "" {
		return &BadRequestError{Message: "tenant_id is required"}
	}
	if !isUUID(req.TenantID) {
		return &BadRequestError{Message: "tenant_id must be a UUID: " + req.TenantID}
	}
	if req.BundleID == "" {
		return &BadRequestError{Message: "bundle_id is required"}
	}
	if req.StripeSessionID == "" {
		return &BadRequestError{Message: "stripe_session_id is required"}
	}
	if req.Email == "" {
		return &BadRequestError{Message: "email is required"}
	}
	return nil
}

// isUUID reports whether s is a syntactically valid RFC 4122 UUID in
// the canonical 8-4-4-4-12 hex form. Stdlib-only (no dependency on
// google/uuid) because this one call is the only reason the broker
// would otherwise need the module.
func isUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, r := range s {
		switch i {
		case 8, 13, 18, 23:
			if r != '-' {
				return false
			}
		default:
			if (r < '0' || r > '9') && (r < 'a' || r > 'f') && (r < 'A' || r > 'F') {
				return false
			}
		}
	}
	return true
}

// MemoryTenantStore is the Phase-1 in-memory TenantStore. Not
// persisted across broker restarts; the Postgres adapter in ADR-0006
// §7 ships in a follow-up PR when the broker grows a Postgres
// dependency. Concurrent access is serialised by a sync.Mutex — the
// Store is called once per provisioning request, so contention is
// bounded by the portal fan-out rate (orders of magnitude below
// anything mutex contention would show up on).
type MemoryTenantStore struct {
	mu       sync.Mutex
	bySess   map[string]*Record
	byTenant map[string]*Record
}

// NewMemoryTenantStore returns an empty MemoryTenantStore ready for
// use.
func NewMemoryTenantStore() *MemoryTenantStore {
	return &MemoryTenantStore{
		bySess:   make(map[string]*Record),
		byTenant: make(map[string]*Record),
	}
}

// Upsert writes a record. Duplicate stripe_session_id overwrites —
// the application-layer probe guards against that, so this path is
// only reached on a fresh provisioning.
func (s *MemoryTenantStore) Upsert(_ context.Context, rec Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	copy := rec
	s.bySess[rec.StripeSessionID] = &copy
	s.byTenant[rec.TenantID] = &copy
	return nil
}

// FindByStripeSessionID returns the record keyed on stripe_session_id
// or ErrNotFound.
func (s *MemoryTenantStore) FindByStripeSessionID(_ context.Context, stripeSessionID string) (*Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.bySess[stripeSessionID]
	if !ok {
		return nil, ErrNotFound
	}
	// Return a copy so callers cannot mutate our internal row.
	cp := *rec
	return &cp, nil
}

// FindByTenantID returns the record keyed on tenant_id, or ErrNotFound.
// Not part of TenantStore — reserved for the follow-up PR that wires
// /internal/subscription_event, whose payload identifies rows by
// tenant_id rather than stripe_session_id.
func (s *MemoryTenantStore) FindByTenantID(_ context.Context, tenantID string) (*Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byTenant[tenantID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := *rec
	return &cp, nil
}
