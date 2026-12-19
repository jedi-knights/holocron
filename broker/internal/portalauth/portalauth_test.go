package portalauth_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	jwt "github.com/golang-jwt/jwt/v5"
	"github.com/jedi-knights/go-logging/pkg/logging"
	"github.com/jedi-knights/go-platform/jwtutil"

	"github.com/jedi-knights/holocron/broker/internal/portalauth"
)

const (
	testAudience = "holocron-portal"
	testKID      = "test-kid"
)

func newSigner(t *testing.T) (*rsa.PrivateKey, jwtutil.KeySource) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	ks := func(_ context.Context, kid string) (*rsa.PublicKey, error) {
		if kid != testKID {
			return nil, unknownKidError{kid: kid}
		}
		return &priv.PublicKey, nil
	}
	return priv, ks
}

type unknownKidError struct{ kid string }

func (e unknownKidError) Error() string { return "unknown kid: " + e.kid }

// mintToken signs an access token with the given scope + aud at the
// given expiry offset. typ=at+jwt matches what login-ui's auth-server
// emits (RFC 9068).
func mintToken(t *testing.T, priv *rsa.PrivateKey, scope string, aud []string, exp time.Duration) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, &jwtutil.Claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    "https://auth.example/portal",
			Subject:   "client-123",
			Audience:  aud,
			IssuedAt:  jwt.NewNumericDate(time.Now()),
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(exp)),
		},
		ClientID: "client-123",
		Scope:    scope,
	})
	tok.Header["kid"] = testKID
	tok.Header["typ"] = "at+jwt"
	signed, err := tok.SignedString(priv)
	if err != nil {
		t.Fatalf("SignedString: %v", err)
	}
	return signed
}

func newMiddleware(t *testing.T, ks jwtutil.KeySource) *portalauth.Middleware {
	t.Helper()
	mw, err := portalauth.New(portalauth.Config{
		KeySource:        ks,
		ExpectedAudience: testAudience,
		Logger:           logging.New(logging.Config{Output: io.Discard}),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return mw
}

func wrapOK(mw *portalauth.Middleware) http.Handler {
	return mw.RequireScope(portalauth.RequiredScope)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
}

func TestRequireScope_AdmitsValidTokenWithRequiredScope(t *testing.T) {
	priv, ks := newSigner(t)
	mw := newMiddleware(t, ks)
	tok := mintToken(t, priv, "portal:provision other:scope", []string{testAudience}, time.Hour)

	req := httptest.NewRequest(http.MethodPost, "/internal/provision", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	wrapOK(mw).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
}

func TestRequireScope_MissingHeaderIs401(t *testing.T) {
	_, ks := newSigner(t)
	mw := newMiddleware(t, ks)
	req := httptest.NewRequest(http.MethodPost, "/internal/provision", nil)
	rec := httptest.NewRecorder()
	wrapOK(mw).ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
}

func TestRequireScope_NonBearerIs401(t *testing.T) {
	_, ks := newSigner(t)
	mw := newMiddleware(t, ks)
	req := httptest.NewRequest(http.MethodPost, "/internal/provision", nil)
	req.Header.Set("Authorization", "Basic deadbeef")
	rec := httptest.NewRecorder()
	wrapOK(mw).ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
}

func TestRequireScope_WrongAudienceIs401(t *testing.T) {
	priv, ks := newSigner(t)
	mw := newMiddleware(t, ks)
	tok := mintToken(t, priv, portalauth.RequiredScope, []string{"not-holocron"}, time.Hour)
	req := httptest.NewRequest(http.MethodPost, "/internal/provision", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	wrapOK(mw).ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
}

func TestRequireScope_ExpiredTokenIs401(t *testing.T) {
	priv, ks := newSigner(t)
	mw := newMiddleware(t, ks)
	tok := mintToken(t, priv, portalauth.RequiredScope, []string{testAudience}, -time.Minute)
	req := httptest.NewRequest(http.MethodPost, "/internal/provision", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	wrapOK(mw).ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
}

func TestRequireScope_MissingScopeIs403(t *testing.T) {
	priv, ks := newSigner(t)
	mw := newMiddleware(t, ks)
	tok := mintToken(t, priv, "unrelated:scope", []string{testAudience}, time.Hour)
	req := httptest.NewRequest(http.MethodPost, "/internal/provision", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	wrapOK(mw).ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", rec.Code)
	}
	var body map[string]any
	_ = json.NewDecoder(rec.Body).Decode(&body)
	if body["error"] != "forbidden" {
		t.Errorf(`error code: want "forbidden", got %v`, body["error"])
	}
}

func TestNew_RejectsMissingDeps(t *testing.T) {
	_, ks := newSigner(t)
	logger := logging.New(logging.Config{Output: io.Discard})
	cases := []struct {
		name string
		cfg  portalauth.Config
	}{
		{"nil KeySource", portalauth.Config{ExpectedAudience: testAudience, Logger: logger}},
		{"empty ExpectedAudience", portalauth.Config{KeySource: ks, Logger: logger}},
		{"nil Logger", portalauth.Config{KeySource: ks, ExpectedAudience: testAudience}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := portalauth.New(tc.cfg); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}
