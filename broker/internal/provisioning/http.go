// http.go hosts the net/http wrapper for Handler.Provision.
package provisioning

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/google/uuid"
)

// MaxBodyBytes caps the request body. Payloads are < 1 KB in
// practice; the cap defends against a malformed caller stalling the
// goroutine on an unbounded read.
const MaxBodyBytes int64 = 64 * 1024

// wireRequest mirrors the JSON shape login-ui's
// holocronservice.PlanActivator.Provision posts (see identity-platform-go
// services/login-ui/internal/adapters/outbound/holocronservice/
// plan_activator.go). Field shape must stay in lockstep with the
// aggregator adapter.
type wireRequest struct {
	TenantID        string `json:"tenant_id"`
	BundleID        string `json:"bundle_id"`
	StripeSessionID string `json:"stripe_session_id"`
	Email           string `json:"email"`
}

// wireResponse mirrors the ADR-0006 §5 response shape. OAuth fields
// are omitempty — Phase 1 does not mint OAuth clients here, the
// aggregator consumes whatever is populated.
type wireResponse struct {
	TenantID                   string `json:"tenant_id"`
	WireEndpoint               string `json:"wire_endpoint"`
	QuotaProfile               string `json:"quota_profile"`
	OAuthClientID              string `json:"oauth_client_id,omitempty"`
	OAuthClientSecretCleartext string `json:"oauth_client_secret_cleartext,omitempty"`
	Created                    bool   `json:"created"`
}

// errorBody matches the stable error envelope cutline's provision
// endpoint uses, so dashboards grepping the portfolio see one shape.
type errorBody struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

// ServeHTTP satisfies http.Handler. Status codes:
//
//   - 201 Created on fresh provisioning.
//   - 200 OK on idempotent replay (same tenant + same bundle).
//   - 400 Bad Request on malformed body / unknown bundle / missing field.
//   - 409 Conflict when tenant already has a different bundle.
//   - 405 Method Not Allowed on anything but POST.
//   - 500 Internal Server Error on infrastructure failure.
//
// JWT auth happens upstream in a composition-root-supplied
// middleware (ADR-0006 §5 scope: portal:provision). This handler
// does not re-validate the token.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required")
		return
	}
	req, err := parseRequest(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	resp, err := h.Provision(r.Context(), req)
	if err != nil {
		writeHandlerError(w, err)
		return
	}
	writeSuccess(w, resp)
}

// parseRequest reads and validates the JSON body.
func parseRequest(r *http.Request) (Request, error) {
	body, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, MaxBodyBytes))
	if err != nil {
		return Request{}, fmt.Errorf("read body: %w", err)
	}
	var wire wireRequest
	if err := json.Unmarshal(body, &wire); err != nil {
		return Request{}, fmt.Errorf("decode body: %w", err)
	}
	return buildRequest(wire)
}

// buildRequest validates required fields and parses the tenant UUID.
func buildRequest(wire wireRequest) (Request, error) {
	if wire.TenantID == "" {
		return Request{}, errors.New("tenant_id is required")
	}
	if wire.BundleID == "" {
		return Request{}, errors.New("bundle_id is required")
	}
	if wire.StripeSessionID == "" {
		return Request{}, errors.New("stripe_session_id is required")
	}
	if wire.Email == "" {
		return Request{}, errors.New("email is required")
	}
	tenantID, err := uuid.Parse(wire.TenantID)
	if err != nil {
		return Request{}, fmt.Errorf("tenant_id is not a valid UUID: %w", err)
	}
	return Request{
		TenantID:        tenantID,
		BundleID:        wire.BundleID,
		StripeSessionID: wire.StripeSessionID,
		Email:           wire.Email,
	}, nil
}

// writeHandlerError maps a Handler.Provision error to an HTTP
// status. Explicit mapping — no reflection — so operators reading
// logs can trace status → category directly.
func writeHandlerError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrBundleConflict):
		writeError(w, http.StatusConflict, "bundle_conflict", err.Error())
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

// writeSuccess encodes a Response at the right status.
func writeSuccess(w http.ResponseWriter, resp *Response) {
	status := http.StatusOK
	if resp.Created {
		status = http.StatusCreated
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(wireResponse{
		TenantID:                   resp.TenantID.String(),
		WireEndpoint:               resp.WireEndpoint,
		QuotaProfile:               resp.QuotaProfile,
		OAuthClientID:              resp.OAuthClientID,
		OAuthClientSecretCleartext: "",
		Created:                    resp.Created,
	})
}
