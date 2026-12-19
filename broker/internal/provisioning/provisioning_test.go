package provisioning_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/provisioning"
)

// ---- test doubles --------------------------------------------------

type fakeRegistrar struct {
	calls   atomic.Int32
	failErr error
	resp    *provisioning.CreateClientResponse
	lastReq provisioning.CreateClientRequest
}

func (f *fakeRegistrar) CreateClient(_ context.Context, req provisioning.CreateClientRequest) (*provisioning.CreateClientResponse, error) {
	f.calls.Add(1)
	f.lastReq = req
	if f.failErr != nil {
		return nil, f.failErr
	}
	if f.resp != nil {
		return f.resp, nil
	}
	return &provisioning.CreateClientResponse{
		ClientID:     "holocron-abc123",
		ClientSecret: "s3cret",
	}, nil
}

// ---- fixtures ------------------------------------------------------

func newSvc(t *testing.T) (*provisioning.Service, *fakeRegistrar, *provisioning.MemoryTenantStore) {
	t.Helper()
	reg := &fakeRegistrar{}
	tenants := provisioning.NewMemoryTenantStore()
	svc, err := provisioning.New(provisioning.Config{
		Registrar:    reg,
		Tenants:      tenants,
		WireEndpoint: "jk-holocron.fly.dev:9092",
		Audience:     "holocron",
		Now:          func() time.Time { return time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return svc, reg, tenants
}

func baseRequest() provisioning.Request {
	return provisioning.Request{
		TenantID:        "7f3a8b00-0000-0000-0000-000000000001",
		BundleID:        "holocron-broker-pro",
		StripeSessionID: "cs_test_abc",
		Email:           "ops@acme.test",
	}
}

// ---- tests ---------------------------------------------------------

func TestProvision_FreshReturnsCreatedTrueAndSecret(t *testing.T) {
	// Arrange
	svc, reg, _ := newSvc(t)

	// Act
	resp, err := svc.Provision(context.Background(), baseRequest())

	// Assert
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if !resp.Created {
		t.Error("expected Created=true on fresh provisioning")
	}
	if resp.OAuthClientSecretCleartext == "" {
		t.Error("expected non-empty secret on fresh path")
	}
	if resp.WireEndpoint != "jk-holocron.fly.dev:9092" {
		t.Errorf("WireEndpoint = %q, want jk-holocron.fly.dev:9092", resp.WireEndpoint)
	}
	if resp.QuotaProfile != "pro" {
		t.Errorf("QuotaProfile = %q, want pro", resp.QuotaProfile)
	}
	// The minted OAuth client's Account claim MUST be the tenant_id —
	// ADR-0006 §1's "account string IS the tenant UUID" invariant.
	if reg.lastReq.Account != baseRequest().TenantID {
		t.Errorf("registrar Account = %q, want tenant_id %q", reg.lastReq.Account, baseRequest().TenantID)
	}
	if reg.lastReq.Audience != "holocron" {
		t.Errorf("registrar Audience = %q, want holocron", reg.lastReq.Audience)
	}
}

func TestProvision_IdempotentReplaySkipsUpstream(t *testing.T) {
	// Arrange
	svc, reg, _ := newSvc(t)
	first, err := svc.Provision(context.Background(), baseRequest())
	if err != nil {
		t.Fatalf("first provision: %v", err)
	}

	// Act — same stripe_session_id must short-circuit at the probe.
	second, err := svc.Provision(context.Background(), baseRequest())

	// Assert
	if err != nil {
		t.Fatalf("second provision: %v", err)
	}
	if second.Created {
		t.Error("expected Created=false on idempotent replay")
	}
	if second.OAuthClientID != first.OAuthClientID {
		t.Errorf("replay OAuthClientID = %q, want %q", second.OAuthClientID, first.OAuthClientID)
	}
	if second.OAuthClientSecretCleartext != "" {
		t.Error("idempotent replay must NOT return the one-time secret")
	}
	if second.QuotaProfile != "pro" {
		t.Errorf("replay QuotaProfile = %q, want pro", second.QuotaProfile)
	}
	if reg.calls.Load() != 1 {
		t.Errorf("registrar calls = %d, want 1 (replay must skip)", reg.calls.Load())
	}
}

func TestProvision_UnknownBundleReturnsBadRequest(t *testing.T) {
	// Arrange
	svc, reg, _ := newSvc(t)
	req := baseRequest()
	req.BundleID = "holocron-broker-does-not-exist"

	// Act
	_, err := svc.Provision(context.Background(), req)

	// Assert
	var badReq *provisioning.BadRequestError
	if !errors.As(err, &badReq) {
		t.Fatalf("expected BadRequestError, got %v", err)
	}
	if !strings.Contains(badReq.Error(), "unknown bundle_id") {
		t.Errorf("error = %q, want contains 'unknown bundle_id'", badReq.Error())
	}
	if reg.calls.Load() != 0 {
		t.Errorf("registrar calls = %d, want 0 on bad bundle", reg.calls.Load())
	}
}

func TestProvision_NonUUIDTenantIDRejected(t *testing.T) {
	// Arrange
	svc, _, _ := newSvc(t)
	req := baseRequest()
	req.TenantID = "not-a-uuid"

	// Act
	_, err := svc.Provision(context.Background(), req)

	// Assert — tenant_id MUST be a UUID per ADR-0034 (the broker's
	// account claim is the stringified entitlements-service account
	// UUID). Accepting non-UUIDs would let a bad fan-out call put the
	// broker into an unlookupable state.
	var badReq *provisioning.BadRequestError
	if !errors.As(err, &badReq) {
		t.Fatalf("expected BadRequestError, got %v", err)
	}
}

func TestProvision_EmptyFieldsRejected(t *testing.T) {
	// Arrange + Act + Assert — each required field rejects empty.
	svc, _, _ := newSvc(t)
	for _, tc := range []struct {
		name   string
		mutate func(*provisioning.Request)
	}{
		{"empty tenant_id", func(r *provisioning.Request) { r.TenantID = "" }},
		{"empty bundle_id", func(r *provisioning.Request) { r.BundleID = "" }},
		{"empty stripe_session_id", func(r *provisioning.Request) { r.StripeSessionID = "" }},
		{"empty email", func(r *provisioning.Request) { r.Email = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := baseRequest()
			tc.mutate(&req)
			_, err := svc.Provision(context.Background(), req)
			var badReq *provisioning.BadRequestError
			if !errors.As(err, &badReq) {
				t.Errorf("expected BadRequestError for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestProvision_RegistrarFailurePropagates(t *testing.T) {
	// Arrange
	svc, reg, tenants := newSvc(t)
	reg.failErr = errors.New("client-registry 503")

	// Act
	_, err := svc.Provision(context.Background(), baseRequest())

	// Assert
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	// Downstream state must not be recorded when upstream fails.
	if _, err := tenants.FindByStripeSessionID(context.Background(), baseRequest().StripeSessionID); !errors.Is(err, provisioning.ErrNotFound) {
		t.Error("expected no tenant record after registrar failure")
	}
}

func TestProvision_StarterBundleResolvesToStarterProfile(t *testing.T) {
	// Arrange — a second bundle in the DefaultBundleQuotaMap.
	svc, _, _ := newSvc(t)
	req := baseRequest()
	req.BundleID = "holocron-broker-starter"
	req.StripeSessionID = "cs_test_starter"

	// Act
	resp, err := svc.Provision(context.Background(), req)

	// Assert
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if resp.QuotaProfile != "starter" {
		t.Errorf("QuotaProfile = %q, want starter", resp.QuotaProfile)
	}
}

func TestNew_ErrorsOnMissingDependencies(t *testing.T) {
	// Arrange + Act + Assert.
	tenants := provisioning.NewMemoryTenantStore()
	for _, tc := range []struct {
		name string
		cfg  provisioning.Config
	}{
		{"nil Registrar", provisioning.Config{Tenants: tenants, WireEndpoint: "x"}},
		{"nil Tenants", provisioning.Config{Registrar: &fakeRegistrar{}, WireEndpoint: "x"}},
		{"empty WireEndpoint", provisioning.Config{Registrar: &fakeRegistrar{}, Tenants: tenants}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := provisioning.New(tc.cfg); err == nil {
				t.Errorf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestMemoryTenantStore_FindByTenantID(t *testing.T) {
	// Arrange
	store := provisioning.NewMemoryTenantStore()
	rec := provisioning.Record{
		TenantID:        "7f3a8b00-0000-0000-0000-000000000001",
		BundleID:        "holocron-broker-pro",
		QuotaProfile:    "pro",
		StripeSessionID: "cs_test",
		OAuthClientID:   "holocron-xyz",
		Email:           "ops@acme.test",
		ProvisionedAt:   time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC),
	}
	if err := store.Upsert(context.Background(), rec); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	// Act
	found, err := store.FindByTenantID(context.Background(), rec.TenantID)

	// Assert
	if err != nil {
		t.Fatalf("FindByTenantID: %v", err)
	}
	if found.OAuthClientID != rec.OAuthClientID {
		t.Errorf("OAuthClientID = %q, want %q", found.OAuthClientID, rec.OAuthClientID)
	}
}
