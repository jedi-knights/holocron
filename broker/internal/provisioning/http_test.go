package provisioning_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/jedi-knights/holocron/broker/internal/provisioning"
)

func validBody() string {
	return `{
		"tenant_id":"00000000-0000-0000-0000-000000000001",
		"bundle_id":"holocron-broker-pro",
		"stripe_session_id":"cs_test_1",
		"email":"ops@acme.test"
	}`
}

func TestServeHTTP_FreshReturns201(t *testing.T) {
	store := newFakeStore()
	h := newHandler(t, store)

	req := httptest.NewRequest(http.MethodPost, "/internal/provision", strings.NewReader(validBody()))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201, body=%s", rec.Code, rec.Body.String())
	}
	var body map[string]any
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body["created"] != true {
		t.Errorf("created: want true, got %v", body["created"])
	}
	if body["wire_endpoint"] != "jk-holocron.fly.dev:9092" {
		t.Errorf("wire_endpoint: got %v", body["wire_endpoint"])
	}
	if body["quota_profile"] != "pro" {
		t.Errorf("quota_profile: got %v", body["quota_profile"])
	}
}

func TestServeHTTP_ReplayReturns200(t *testing.T) {
	store := newFakeStore()
	tenantID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	store.byTenant[tenantID] = &provisioning.Tenant{
		TenantID:     tenantID,
		BundleID:     "holocron-broker-pro",
		QuotaProfile: "pro",
	}
	h := newHandler(t, store)

	req := httptest.NewRequest(http.MethodPost, "/internal/provision", strings.NewReader(validBody()))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var body map[string]any
	_ = json.NewDecoder(rec.Body).Decode(&body)
	if body["created"] != false {
		t.Errorf("created: want false, got %v", body["created"])
	}
}

func TestServeHTTP_ConflictReturns409(t *testing.T) {
	store := newFakeStore()
	tenantID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	store.byTenant[tenantID] = &provisioning.Tenant{
		TenantID: tenantID,
		BundleID: "holocron-broker-starter",
	}
	h := newHandler(t, store)

	req := httptest.NewRequest(http.MethodPost, "/internal/provision", strings.NewReader(validBody()))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", rec.Code)
	}
	var body map[string]any
	_ = json.NewDecoder(rec.Body).Decode(&body)
	if body["error"] != "bundle_conflict" {
		t.Errorf("error code: want bundle_conflict, got %v", body["error"])
	}
}

func TestServeHTTP_MissingFieldsReturn400(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"missing tenant_id", `{"bundle_id":"holocron-broker-pro","stripe_session_id":"cs","email":"e@x"}`},
		{"missing bundle_id", `{"tenant_id":"00000000-0000-0000-0000-000000000001","stripe_session_id":"cs","email":"e@x"}`},
		{"missing stripe_session_id", `{"tenant_id":"00000000-0000-0000-0000-000000000001","bundle_id":"holocron-broker-pro","email":"e@x"}`},
		{"missing email", `{"tenant_id":"00000000-0000-0000-0000-000000000001","bundle_id":"holocron-broker-pro","stripe_session_id":"cs"}`},
		{"bad tenant uuid", `{"tenant_id":"not-a-uuid","bundle_id":"holocron-broker-pro","stripe_session_id":"cs","email":"e@x"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHandler(t, newFakeStore())
			req := httptest.NewRequest(http.MethodPost, "/internal/provision", strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestServeHTTP_NonPostReturns405(t *testing.T) {
	h := newHandler(t, newFakeStore())
	req := httptest.NewRequest(http.MethodGet, "/internal/provision", http.NoBody)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rec.Code)
	}
}

func TestServeHTTP_MalformedJSONReturns400(t *testing.T) {
	h := newHandler(t, newFakeStore())
	req := httptest.NewRequest(http.MethodPost, "/internal/provision", bytes.NewReader([]byte(`{bad`)))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}
