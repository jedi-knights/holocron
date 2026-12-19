package subscriptionevent_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jedi-knights/holocron/broker/internal/subscriptionevent"
)

func validBody() string {
	return `{
		"tenant_id":"00000000-0000-0000-0000-000000000001",
		"bundle_id":"holocron-broker-pro",
		"stripe_event_id":"evt_1",
		"stripe_event_type":"customer.subscription.updated",
		"stripe_subscription_id":"sub_1",
		"subscription_status":"active"
	}`
}

func TestServeHTTP_HappyPathReturns200(t *testing.T) {
	upd := &fakeUpdater{}
	h := newHandler(t, upd)

	req := httptest.NewRequest(http.MethodPost, "/internal/subscription_event", strings.NewReader(validBody()))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if upd.active != 1 {
		t.Errorf("MarkActive = %d, want 1", upd.active)
	}
}

func TestServeHTTP_TenantNotFoundReturns404(t *testing.T) {
	upd := &fakeUpdater{err: subscriptionevent.ErrTenantNotFound}
	h := newHandler(t, upd)

	req := httptest.NewRequest(http.MethodPost, "/internal/subscription_event", strings.NewReader(validBody()))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	var body map[string]any
	_ = json.NewDecoder(rec.Body).Decode(&body)
	if body["error"] != "tenant_not_found" {
		t.Errorf("error code: want tenant_not_found, got %v", body["error"])
	}
}

func TestServeHTTP_MissingFieldsReturn400(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"missing tenant_id", `{"bundle_id":"b","stripe_event_id":"e","stripe_event_type":"t"}`},
		{"missing bundle_id", `{"tenant_id":"00000000-0000-0000-0000-000000000001","stripe_event_id":"e","stripe_event_type":"t"}`},
		{"missing event_id", `{"tenant_id":"00000000-0000-0000-0000-000000000001","bundle_id":"b","stripe_event_type":"t"}`},
		{"missing event_type", `{"tenant_id":"00000000-0000-0000-0000-000000000001","bundle_id":"b","stripe_event_id":"e"}`},
		{"bad tenant uuid", `{"tenant_id":"not-a-uuid","bundle_id":"b","stripe_event_id":"e","stripe_event_type":"t"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHandler(t, &fakeUpdater{})
			req := httptest.NewRequest(http.MethodPost, "/internal/subscription_event", strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestServeHTTP_NonPostReturns405(t *testing.T) {
	h := newHandler(t, &fakeUpdater{})
	req := httptest.NewRequest(http.MethodGet, "/internal/subscription_event", http.NoBody)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rec.Code)
	}
}

func TestServeHTTP_MalformedJSONReturns400(t *testing.T) {
	h := newHandler(t, &fakeUpdater{})
	req := httptest.NewRequest(http.MethodPost, "/internal/subscription_event", bytes.NewReader([]byte(`{bad`)))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}
