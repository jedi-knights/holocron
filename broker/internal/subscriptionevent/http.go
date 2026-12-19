// http.go hosts the net/http wrapper for Handler.Process.
package subscriptionevent

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/google/uuid"
)

// MaxBodyBytes caps the request body. Forwarded events are < 2 KB
// in practice; the cap defends against an unbounded body stalling
// the goroutine.
const MaxBodyBytes int64 = 64 * 1024

// wireRequest mirrors the JSON shape login-ui's
// holocronservice.PlanActivator.Dispatch posts (see
// identity-platform-go services/login-ui/internal/adapters/outbound/
// holocronservice/subscription_event_forwarder.go — a direct mirror
// of the cutline shape). Field drift here fails the cross-repo
// acceptance test.
type wireRequest struct {
	TenantID             string `json:"tenant_id"`
	BundleID             string `json:"bundle_id"`
	StripeEventID        string `json:"stripe_event_id"`
	StripeEventType      string `json:"stripe_event_type"`
	StripeSubscriptionID string `json:"stripe_subscription_id,omitempty"`
	StripeInvoiceID      string `json:"stripe_invoice_id,omitempty"`
	SubscriptionStatus   string `json:"subscription_status,omitempty"`
}

// errorBody matches the shape every holocron HTTP surface emits so
// dashboards grep one schema.
type errorBody struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

// ServeHTTP satisfies http.Handler. Status codes:
//
//   - 200 OK on applied or idempotent no-op.
//   - 400 Bad Request on malformed body / missing required fields.
//   - 404 Not Found when the tenant has no broker_tenants row.
//   - 405 Method Not Allowed on anything but POST.
//   - 500 Internal Server Error on infrastructure failure.
//
// JWT auth happens upstream (ADR-0006 §6 scope: portal:provision).
// This handler does not re-validate the token.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required")
		return
	}
	event, err := parseEvent(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	if err := h.Process(r.Context(), event); err != nil {
		writeHandlerError(w, err)
		return
	}
	writeAccepted(w)
}

// parseEvent reads + decodes + validates the body.
func parseEvent(r *http.Request) (Event, error) {
	body, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, MaxBodyBytes))
	if err != nil {
		return Event{}, fmt.Errorf("read body: %w", err)
	}
	var wire wireRequest
	if err := json.Unmarshal(body, &wire); err != nil {
		return Event{}, fmt.Errorf("decode body: %w", err)
	}
	return buildEvent(wire)
}

// buildEvent validates required fields and parses the UUID.
func buildEvent(wire wireRequest) (Event, error) {
	if wire.TenantID == "" {
		return Event{}, errors.New("tenant_id is required")
	}
	if wire.BundleID == "" {
		return Event{}, errors.New("bundle_id is required")
	}
	if wire.StripeEventID == "" {
		return Event{}, errors.New("stripe_event_id is required")
	}
	if wire.StripeEventType == "" {
		return Event{}, errors.New("stripe_event_type is required")
	}
	tenantID, err := uuid.Parse(wire.TenantID)
	if err != nil {
		return Event{}, fmt.Errorf("tenant_id is not a valid UUID: %w", err)
	}
	return Event{
		TenantID:             tenantID,
		BundleID:             wire.BundleID,
		StripeEventID:        wire.StripeEventID,
		StripeEventType:      wire.StripeEventType,
		StripeSubscriptionID: wire.StripeSubscriptionID,
		StripeInvoiceID:      wire.StripeInvoiceID,
		SubscriptionStatus:   wire.SubscriptionStatus,
	}, nil
}

// writeHandlerError maps Handler.Process errors to HTTP statuses.
func writeHandlerError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrTenantNotFound):
		writeError(w, http.StatusNotFound, "tenant_not_found", err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "internal", err.Error())
	}
}

// writeError encodes the canonical error body.
func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errorBody{Error: code, Message: message})
}

// writeAccepted is the single 200 success path. The body is minimal
// — the aggregator logs by stripe_event_id and does not consume the
// response.
func writeAccepted(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "accepted"})
}
