package provisioning_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/provisioning"
)

func newHandler(t *testing.T) http.Handler {
	t.Helper()
	svc, _, _ := newSvc(t)
	return provisioning.NewHandler(svc, nil)
}

func doJSON(handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	return w
}

type provisionResponse struct {
	TenantID                   string `json:"tenant_id"`
	OAuthClientID              string `json:"oauth_client_id"`
	OAuthClientSecretCleartext string `json:"oauth_client_secret_cleartext,omitempty"`
	WireEndpoint               string `json:"wire_endpoint"`
	QuotaProfile               string `json:"quota_profile"`
	Created                    bool   `json:"created"`
}

func decode(t *testing.T, w *httptest.ResponseRecorder) provisionResponse {
	t.Helper()
	var r provisionResponse
	if err := json.Unmarshal(w.Body.Bytes(), &r); err != nil {
		t.Fatalf("unmarshal: %v; body: %s", err, w.Body.String())
	}
	return r
}

func TestHandler_FreshReturns201AndSecret(t *testing.T) {
	// Arrange
	handler := newHandler(t)

	// Act
	w := doJSON(handler, http.MethodPost, "/internal/provision", `{
		"tenant_id":"7f3a8b00-0000-0000-0000-000000000001",
		"bundle_id":"holocron-broker-pro",
		"stripe_session_id":"cs_test_fresh",
		"email":"ops@acme.test"
	}`)

	// Assert
	if w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body: %s", w.Code, w.Body.String())
	}
	resp := decode(t, w)
	if resp.OAuthClientSecretCleartext == "" {
		t.Error("expected non-empty secret on fresh path")
	}
	if !resp.Created {
		t.Error("expected created=true on fresh provisioning")
	}
	if resp.WireEndpoint == "" {
		t.Error("expected non-empty wire_endpoint")
	}
}

func TestHandler_ReplayReturns200NoSecret(t *testing.T) {
	// Arrange
	handler := newHandler(t)
	body := `{
		"tenant_id":"7f3a8b00-0000-0000-0000-000000000001",
		"bundle_id":"holocron-broker-pro",
		"stripe_session_id":"cs_test_replay",
		"email":"ops@acme.test"
	}`
	first := doJSON(handler, http.MethodPost, "/internal/provision", body)
	firstResp := decode(t, first)

	// Act — same stripe_session_id must idempotently replay.
	w := doJSON(handler, http.MethodPost, "/internal/provision", body)

	// Assert
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 on replay; body: %s", w.Code, w.Body.String())
	}
	resp := decode(t, w)
	if resp.OAuthClientID != firstResp.OAuthClientID {
		t.Errorf("replay oauth_client_id = %q, want %q", resp.OAuthClientID, firstResp.OAuthClientID)
	}
	if resp.OAuthClientSecretCleartext != "" {
		t.Error("replay must omit the one-time secret")
	}
	if resp.Created {
		t.Error("replay must report created=false")
	}
}

func TestHandler_400OnMalformedJSON(t *testing.T) {
	// Arrange
	handler := newHandler(t)

	// Act
	w := doJSON(handler, http.MethodPost, "/internal/provision", `{not-json`)

	// Assert
	if w.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400; body: %s", w.Code, w.Body.String())
	}
}

func TestHandler_400OnMissingField(t *testing.T) {
	// Arrange
	handler := newHandler(t)

	// Act — missing stripe_session_id.
	w := doJSON(handler, http.MethodPost, "/internal/provision", `{
		"tenant_id":"7f3a8b00-0000-0000-0000-000000000001",
		"bundle_id":"holocron-broker-pro",
		"email":"ops@acme.test"
	}`)

	// Assert
	if w.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400; body: %s", w.Code, w.Body.String())
	}
}

func TestHandler_400OnNonUUIDTenantID(t *testing.T) {
	// Arrange
	handler := newHandler(t)

	// Act
	w := doJSON(handler, http.MethodPost, "/internal/provision", `{
		"tenant_id":"not-a-uuid",
		"bundle_id":"holocron-broker-pro",
		"stripe_session_id":"cs_test",
		"email":"ops@acme.test"
	}`)

	// Assert
	if w.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400 on non-UUID tenant_id; body: %s", w.Code, w.Body.String())
	}
}

func TestHandler_400OnUnknownBundle(t *testing.T) {
	// Arrange
	handler := newHandler(t)

	// Act
	w := doJSON(handler, http.MethodPost, "/internal/provision", `{
		"tenant_id":"7f3a8b00-0000-0000-0000-000000000001",
		"bundle_id":"holocron-broker-ultramax",
		"stripe_session_id":"cs_test",
		"email":"ops@acme.test"
	}`)

	// Assert
	if w.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400; body: %s", w.Code, w.Body.String())
	}
}

// keep time import honest when the test harness fixture uses it
// indirectly via newSvc.
var _ = time.UTC
