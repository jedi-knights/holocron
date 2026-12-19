package provisioning_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jedi-knights/go-logging/pkg/logging"

	"github.com/jedi-knights/holocron/broker/internal/provisioning"
)

type fakeStore struct {
	byTenant map[uuid.UUID]*provisioning.Tenant
	inserts  []provisioning.Tenant
	getErr   error
	putErr   error
}

func newFakeStore() *fakeStore {
	return &fakeStore{byTenant: map[uuid.UUID]*provisioning.Tenant{}}
}

func (f *fakeStore) GetByTenant(_ context.Context, tenantID uuid.UUID) (*provisioning.Tenant, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	t, ok := f.byTenant[tenantID]
	if !ok {
		return nil, provisioning.ErrTenantNotFound
	}
	return t, nil
}

func (f *fakeStore) Insert(_ context.Context, t provisioning.Tenant) error {
	if f.putErr != nil {
		return f.putErr
	}
	f.inserts = append(f.inserts, t)
	f.byTenant[t.TenantID] = &t
	return nil
}

func testLogger() logging.Logger {
	return logging.New(logging.Config{Output: io.Discard})
}

func newHandler(t *testing.T, store *fakeStore) *provisioning.Handler {
	t.Helper()
	h, err := provisioning.New(provisioning.Config{
		Store:        store,
		WireEndpoint: "jk-holocron.fly.dev:9092",
		Logger:       testLogger(),
		Now:          func() time.Time { return time.Unix(1_700_000_000, 0).UTC() },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return h
}

func validRequest() provisioning.Request {
	return provisioning.Request{
		TenantID:        uuid.MustParse("00000000-0000-0000-0000-000000000001"),
		BundleID:        "holocron-broker-pro",
		StripeSessionID: "cs_test_1",
		Email:           "ops@acme.test",
	}
}

func TestProvision_FreshInsertsTenantRow(t *testing.T) {
	store := newFakeStore()
	h := newHandler(t, store)

	resp, err := h.Provision(context.Background(), validRequest())
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if !resp.Created {
		t.Error("Created = false, want true")
	}
	if resp.QuotaProfile != "pro" {
		t.Errorf("QuotaProfile: want pro, got %q", resp.QuotaProfile)
	}
	if resp.WireEndpoint != "jk-holocron.fly.dev:9092" {
		t.Errorf("WireEndpoint: got %q", resp.WireEndpoint)
	}
	if len(store.inserts) != 1 {
		t.Fatalf("inserts = %d, want 1", len(store.inserts))
	}
	got := store.inserts[0]
	if got.BundleID != "holocron-broker-pro" {
		t.Errorf("BundleID: got %q", got.BundleID)
	}
	if got.QuotaProfile != "pro" {
		t.Errorf("QuotaProfile (row): got %q", got.QuotaProfile)
	}
	if got.StripeSessionID != "cs_test_1" {
		t.Errorf("StripeSessionID: got %q", got.StripeSessionID)
	}
}

func TestProvision_ReplaySameBundleReturnsExistingRow(t *testing.T) {
	store := newFakeStore()
	tenantID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	store.byTenant[tenantID] = &provisioning.Tenant{
		TenantID:     tenantID,
		BundleID:     "holocron-broker-pro",
		QuotaProfile: "pro",
	}
	h := newHandler(t, store)

	resp, err := h.Provision(context.Background(), validRequest())
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if resp.Created {
		t.Error("Created = true, want false on replay")
	}
	if len(store.inserts) != 0 {
		t.Error("replay must not insert")
	}
}

func TestProvision_DifferentBundleReturnsConflict(t *testing.T) {
	store := newFakeStore()
	tenantID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	store.byTenant[tenantID] = &provisioning.Tenant{
		TenantID: tenantID,
		BundleID: "holocron-broker-starter", // request will ask for "pro"
	}
	h := newHandler(t, store)

	_, err := h.Provision(context.Background(), validRequest())
	if !errors.Is(err, provisioning.ErrBundleConflict) {
		t.Fatalf("err = %v, want ErrBundleConflict", err)
	}
}

func TestProvision_UnknownBundleIsBadRequest(t *testing.T) {
	store := newFakeStore()
	h := newHandler(t, store)
	req := validRequest()
	req.BundleID = "not-a-bundle"

	_, err := h.Provision(context.Background(), req)
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "unknown bundle_id") {
		t.Errorf("err = %v, want unknown bundle_id", err)
	}
}

func TestProvision_InsertErrorSurfaces(t *testing.T) {
	store := newFakeStore()
	store.putErr = errors.New("unique violation")
	h := newHandler(t, store)
	if _, err := h.Provision(context.Background(), validRequest()); err == nil {
		t.Fatal("expected error")
	}
}

func TestProvision_CustomBundleCatalog(t *testing.T) {
	store := newFakeStore()
	h, err := provisioning.New(provisioning.Config{
		Store:        store,
		WireEndpoint: "wire:9092",
		Logger:       testLogger(),
		Bundles: provisioning.BundleCatalog{
			"holocron-broker-enterprise": "enterprise",
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	req := validRequest()
	req.BundleID = "holocron-broker-enterprise"
	resp, err := h.Provision(context.Background(), req)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if resp.QuotaProfile != "enterprise" {
		t.Errorf("QuotaProfile: want enterprise, got %q", resp.QuotaProfile)
	}
}

func TestNew_RejectsMissingDeps(t *testing.T) {
	validCfg := func() provisioning.Config {
		return provisioning.Config{
			Store:        newFakeStore(),
			WireEndpoint: "wire:9092",
			Logger:       testLogger(),
		}
	}
	for _, tc := range []struct {
		name   string
		mutate func(*provisioning.Config)
	}{
		{"nil Store", func(c *provisioning.Config) { c.Store = nil }},
		{"empty WireEndpoint", func(c *provisioning.Config) { c.WireEndpoint = "" }},
		{"nil Logger", func(c *provisioning.Config) { c.Logger = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validCfg()
			tc.mutate(&cfg)
			if _, err := provisioning.New(cfg); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}
