// Package portalauth gates the ADR-0033 /internal/* portal endpoints
// behind a JWT with the required scope. Composition root wraps each
// portal-facing http.Handler with RequireScope before mounting on the
// provisioning listener, so the mounting code (cmd/holocrond/main.go)
// stays transport-agnostic.
//
// Sibling to the broker's existing internal/auth.JWKSVerifier: that
// package validates wire-protocol handshakes and returns a Principal;
// portalauth validates HTTP requests on the provisioning listener and
// returns nothing beyond "pass/fail" — the handler consumes the raw
// JWT no further. Both talk to the same identity-platform-go issuer
// but their decision shapes differ enough that one middleware does
// not fit both.
package portalauth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/jedi-knights/go-logging/pkg/logging"
	"github.com/jedi-knights/go-platform/jwtutil"
)

// RequiredScope is the fixed scope ADR-0033 mandates for portal
// fan-out callers. Login-ui mints tokens with exactly this scope;
// any other scope value fails the check as 403.
const RequiredScope = "portal:provision"

// bearerScheme is the fixed prefix the Authorization header must use,
// with a trailing space (RFC 6750 §2.1). Compared case-sensitively.
const bearerScheme = "Bearer "

// errorBody matches the shape every holocron HTTP surface emits so
// dashboards grepping for a stable JSON schema pick these up.
type errorBody struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

// Config carries the middleware's dependencies. All fields are
// required; the composition root fills them from env.
type Config struct {
	// KeySource resolves kid → public key from the issuer's JWKS.
	// Build via NewJWKSKeySource in this package, or supply a
	// test double directly.
	KeySource jwtutil.KeySource

	// ExpectedAudience is the token's required aud claim. Prevents
	// a token minted for a different relying party from unlocking
	// the broker's portal endpoints (RFC 8725 §3.9).
	ExpectedAudience string

	// Logger receives one structured record per rejection so
	// operators can diagnose 401/403 patterns.
	Logger logging.Logger
}

// Middleware is the constructed per-handler gate. Build via New; its
// RequireScope method is the operator-facing surface — wrap the raw
// handler at composition time, then mount on the mux.
type Middleware struct {
	logger   logging.Logger
	ks       jwtutil.KeySource
	audience string
}

// New returns a Middleware wired with cfg. Returns an error if any
// required field is unset — composition errors should fail at
// startup, not on the first portal request.
func New(cfg Config) (*Middleware, error) {
	if cfg.KeySource == nil {
		return nil, errors.New("portalauth: KeySource is required")
	}
	if cfg.ExpectedAudience == "" {
		return nil, errors.New("portalauth: ExpectedAudience is required")
	}
	if cfg.Logger == nil {
		return nil, errors.New("portalauth: Logger is required")
	}
	return &Middleware{
		ks:       cfg.KeySource,
		audience: cfg.ExpectedAudience,
		logger:   cfg.Logger,
	}, nil
}

// RequireScope returns an http.Handler wrapper that admits only
// requests carrying a valid RS256 JWT with the required scope.
//
// Rejection shape:
//   - 401 Unauthorized: missing header, malformed Bearer, bad
//     signature, expired, wrong aud.
//   - 403 Forbidden: token valid but scope claim does not include
//     the required value.
func (m *Middleware) RequireScope(required string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tok, status, reason := m.parseAndCheck(r.Context(), r, required)
			if tok == "" {
				m.logger.InfoContext(r.Context(), "portalauth: reject",
					"status", status, "reason", reason, "path", r.URL.Path)
				writeError(w, status, httpCodeFor(status), reason)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// parseAndCheck is the pure decision path — returns the raw token
// string on success, or (empty, status, reason) on rejection. Split
// so RequireScope stays small enough to keep the handler-shape
// boilerplate and the decision logic readable in one glance.
func (m *Middleware) parseAndCheck(ctx context.Context, r *http.Request, required string) (string, int, string) {
	raw, err := readBearer(r)
	if err != nil {
		return "", http.StatusUnauthorized, err.Error()
	}
	claims, err := jwtutil.ParseRS256(ctx, raw, m.ks)
	if err != nil {
		return "", http.StatusUnauthorized, fmt.Sprintf("invalid token: %v", err)
	}
	if !audienceAllowed(claims.Audience, m.audience) {
		return "", http.StatusUnauthorized, "token audience does not match"
	}
	if !scopeContains(claims.Scope, required) {
		return "", http.StatusForbidden, "scope " + required + " is required"
	}
	return raw, 0, ""
}

// readBearer extracts the raw token from the Authorization header.
func readBearer(r *http.Request) (string, error) {
	h := r.Header.Get("Authorization")
	if h == "" {
		return "", errors.New("missing Authorization header")
	}
	if !strings.HasPrefix(h, bearerScheme) {
		return "", errors.New("authorization header must use Bearer scheme")
	}
	tok := strings.TrimSpace(strings.TrimPrefix(h, bearerScheme))
	if tok == "" {
		return "", errors.New("bearer token is empty")
	}
	return tok, nil
}

// audienceAllowed reports whether the required audience is present
// in the token's aud claim.
func audienceAllowed(got []string, want string) bool {
	for _, a := range got {
		if a == want {
			return true
		}
	}
	return false
}

// scopeContains checks whether the space-separated scope claim
// (RFC 6749 §3.3) contains the required value.
func scopeContains(scope, required string) bool {
	for _, s := range strings.Fields(scope) {
		if s == required {
			return true
		}
	}
	return false
}

// writeError encodes the canonical error body.
func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errorBody{Error: code, Message: message})
}

// httpCodeFor maps a numeric status to the error-body "error" code
// string so dashboards filter cleanly.
func httpCodeFor(status int) string {
	switch status {
	case http.StatusUnauthorized:
		return "unauthorized"
	case http.StatusForbidden:
		return "forbidden"
	default:
		return "bad_request"
	}
}
