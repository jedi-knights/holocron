// handler.go wires POST /internal/provision onto a stdlib
// http.Handler. The handler is a thin JSON-to-Request translation
// layer — all business logic lives on Service.
//
// Auth: not applied at this layer. The ADR specifies JWT scope
// portal:provision, but the follow-up PR that wires a dedicated
// private listener on the broker (ADR-0006 §5) applies the
// middleware there. This file builds the handler shape so the
// listener PR is a composition change, not a code change.

package provisioning

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
)

// internalProvisionRequest is the wire-level request shape. Mirrors
// provisioning.Request field-for-field.
type internalProvisionRequest struct {
	TenantID        string `json:"tenant_id"`
	BundleID        string `json:"bundle_id"`
	StripeSessionID string `json:"stripe_session_id"`
	Email           string `json:"email"`
}

// internalProvisionResponse is the wire-level response. The secret
// is populated only on the fresh path; on an idempotent replay the
// field is omitted via omitempty.
type internalProvisionResponse struct {
	TenantID                   string `json:"tenant_id"`
	OAuthClientID              string `json:"oauth_client_id"`
	OAuthClientSecretCleartext string `json:"oauth_client_secret_cleartext,omitempty"`
	WireEndpoint               string `json:"wire_endpoint"`
	QuotaProfile               string `json:"quota_profile"`
	Created                    bool   `json:"created"`
}

// NewHandler wraps a Service into an http.Handler. logger may be nil
// — a nil logger is a no-op (slog.Default is not used because the
// broker's composition root threads its own logger).
func NewHandler(svc *Service, logger *slog.Logger) http.Handler {
	return &handler{svc: svc, logger: logger}
}

type handler struct {
	svc    *Service
	logger *slog.Logger
}

// ServeHTTP translates and dispatches. Status codes:
//
//   - 201 Created on fresh provisioning
//   - 200 OK     on idempotent replay (secret omitted)
//   - 400 Bad Request on malformed body / missing field / unknown bundle
//   - 500 Internal Server Error on any other failure
func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body internalProvisionRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid_request", "malformed JSON body")
		return
	}
	resp, err := h.svc.Provision(r.Context(), Request(body))
	if err != nil {
		var badReq *BadRequestError
		if errors.As(err, &badReq) {
			h.writeError(w, http.StatusBadRequest, "invalid_request", badReq.Message)
			return
		}
		if h.logger != nil {
			h.logger.ErrorContext(r.Context(), "internal/provision: unexpected failure", "err", err.Error())
		}
		h.writeError(w, http.StatusInternalServerError, "server_error", "internal error")
		return
	}
	status := http.StatusOK
	if resp.Created {
		status = http.StatusCreated
	}
	h.writeJSON(w, status, internalProvisionResponse{
		TenantID:                   resp.TenantID,
		OAuthClientID:              resp.OAuthClientID,
		OAuthClientSecretCleartext: resp.OAuthClientSecretCleartext,
		WireEndpoint:               resp.WireEndpoint,
		QuotaProfile:               resp.QuotaProfile,
		Created:                    resp.Created,
	})
}

func (h *handler) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil && h.logger != nil {
		h.logger.Error("internal/provision: encode response", "err", err.Error())
	}
}

func (h *handler) writeError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(map[string]string{"error": code, "message": msg}); err != nil && h.logger != nil {
		h.logger.Error("internal/provision: encode error response", "err", err.Error())
	}
}
