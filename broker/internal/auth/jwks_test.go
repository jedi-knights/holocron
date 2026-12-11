package auth_test

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/auth"
)

// jwksTestIssuer runs an in-process JWKS endpoint and mints RS256
// tokens whose header kid matches a key in the JWKS. Built on
// crypto/rsa + encoding/json — no third-party JWT dependency, matching
// the Ed25519 verifier's style.
type jwksTestIssuer struct {
	t        *testing.T
	key      *rsa.PrivateKey
	kid      string
	server   *httptest.Server
	issuer   string
	audience string

	mu      sync.Mutex
	fetches int
}

func newJWKSTestIssuer(t *testing.T, issuer, audience string) *jwksTestIssuer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	ji := &jwksTestIssuer{
		t:        t,
		key:      key,
		kid:      "k1",
		issuer:   issuer,
		audience: audience,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/jwks.json", func(w http.ResponseWriter, _ *http.Request) {
		ji.mu.Lock()
		ji.fetches++
		doc := ji.jwksLocked()
		ji.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(doc); err != nil {
			t.Errorf("encode jwks: %v", err)
		}
	})
	ji.server = httptest.NewServer(mux)
	t.Cleanup(ji.server.Close)
	return ji
}

// rotate replaces the issuer's key with a freshly-generated one under
// a new kid. After rotate, tokens signed with the previous key still
// decode against cached keysets but cannot be verified against a
// refreshed verifier.
func (ji *jwksTestIssuer) rotate(newKid string) {
	ji.t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		ji.t.Fatalf("generate rsa key: %v", err)
	}
	ji.mu.Lock()
	ji.key = key
	ji.kid = newKid
	ji.mu.Unlock()
}

// fetchCount returns the number of times the JWKS endpoint has been
// hit. Used to pin cooldown behavior without reaching into verifier
// internals.
func (ji *jwksTestIssuer) fetchCount() int {
	ji.mu.Lock()
	defer ji.mu.Unlock()
	return ji.fetches
}

func (ji *jwksTestIssuer) jwksURL() string {
	return ji.server.URL + "/.well-known/jwks.json"
}

// jwksLocked builds the JWKS document. Callers hold ji.mu.
func (ji *jwksTestIssuer) jwksLocked() map[string]any {
	n := base64.RawURLEncoding.EncodeToString(ji.key.N.Bytes())
	e := base64.RawURLEncoding.EncodeToString(big.NewInt(int64(ji.key.E)).Bytes())
	return map[string]any{
		"keys": []map[string]any{
			{
				"kty": "RSA",
				"kid": ji.kid,
				"use": "sig",
				"alg": "RS256",
				"n":   n,
				"e":   e,
			},
		},
	}
}

// mint signs an RS256 JWT with the issuer's current key. Fields map
// directly to the RFC 9068 claim set identity-platform-go issues.
func (ji *jwksTestIssuer) mint(sub string, scopes []string, exp time.Time) []byte {
	ji.t.Helper()
	return ji.sign(
		map[string]any{"alg": "RS256", "typ": "at+jwt", "kid": ji.kid},
		map[string]any{
			"sub":   sub,
			"iss":   ji.issuer,
			"aud":   ji.audience,
			"exp":   exp.Unix(),
			"iat":   time.Now().Unix(),
			"scope": strings.Join(scopes, " "),
		},
	)
}

// sign produces a JWT with arbitrary header and claim fields, signed
// with the issuer's RSA key. Used by negative-case tests to inject
// specific defects — a wrong alg, missing kid, wrong iss, etc.
func (ji *jwksTestIssuer) sign(header, claims map[string]any) []byte {
	ji.t.Helper()
	return ji.signWithKey(ji.key, header, claims)
}

// signWithKey is sign() with a caller-supplied signing key. Used by
// the bad-signature test, which signs with a different RSA key than
// the one published in the JWKS.
func (ji *jwksTestIssuer) signWithKey(key *rsa.PrivateKey, header, claims map[string]any) []byte {
	ji.t.Helper()
	headerJSON, err := json.Marshal(header)
	if err != nil {
		ji.t.Fatalf("marshal header: %v", err)
	}
	claimsJSON, err := json.Marshal(claims)
	if err != nil {
		ji.t.Fatalf("marshal claims: %v", err)
	}
	enc := base64.RawURLEncoding
	signingInput := enc.EncodeToString(headerJSON) + "." + enc.EncodeToString(claimsJSON)
	h := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, h[:])
	if err != nil {
		ji.t.Fatalf("sign: %v", err)
	}
	return []byte(signingInput + "." + enc.EncodeToString(sig))
}

// happyClaims returns the baseline claim set every negative test
// starts from. Tests clone this and mutate one field.
func (ji *jwksTestIssuer) happyClaims(sub string) map[string]any {
	return map[string]any{
		"sub":   sub,
		"iss":   ji.issuer,
		"aud":   ji.audience,
		"exp":   time.Now().Add(5 * time.Minute).Unix(),
		"iat":   time.Now().Unix(),
		"scope": "produce:events",
	}
}

func (ji *jwksTestIssuer) happyHeader() map[string]any {
	return map[string]any{"alg": "RS256", "typ": "at+jwt", "kid": ji.kid}
}

func TestJWKSVerifier_VerifiesValidRS256Token(t *testing.T) {
	// Arrange
	const (
		issuer   = "https://jk-api-gateway.fly.dev"
		audience = "holocron-broker"
	)
	ji := newJWKSTestIssuer(t, issuer, audience)

	v, err := auth.NewJWKSVerifier(ji.jwksURL(), issuer, audience)
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}

	token := ji.mint("billing-svc-01", []string{"produce:events", "consume:orders"}, time.Now().Add(5*time.Minute))

	// Act
	p, err := v.Verify(auth.Credential{Kind: auth.CredentialJWT, Bytes: token})

	// Assert
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if p.Subject != "billing-svc-01" {
		t.Errorf("Subject = %q, want %q", p.Subject, "billing-svc-01")
	}
	if p.Source != auth.SourceJWT {
		t.Errorf("Source = %q, want %q", p.Source, auth.SourceJWT)
	}
	if len(p.Scopes) != 2 || p.Scopes[0] != "produce:events" || p.Scopes[1] != "consume:orders" {
		t.Errorf("Scopes = %v, want [produce:events consume:orders]", p.Scopes)
	}
}

func TestJWKSVerifier_AcceptsAudienceArrayContainingExpected(t *testing.T) {
	// Arrange
	const (
		issuer   = "https://jk-api-gateway.fly.dev"
		audience = "holocron-broker"
	)
	ji := newJWKSTestIssuer(t, issuer, audience)
	v, err := auth.NewJWKSVerifier(ji.jwksURL(), issuer, audience)
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	// RFC 7519 §4.1.3 — aud may be a string or array of strings.
	claims := ji.happyClaims("svc-01")
	claims["aud"] = []string{"other-service", audience, "another"}
	token := ji.sign(ji.happyHeader(), claims)

	// Act
	p, err := v.Verify(auth.Credential{Kind: auth.CredentialJWT, Bytes: token})

	// Assert
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if p.Subject != "svc-01" {
		t.Errorf("Subject = %q, want %q", p.Subject, "svc-01")
	}
}

// TestJWKSVerifier_Rejections exercises the error paths that a
// production-shaped RS256+JWKS verifier must close. Each row builds
// a token from a happy baseline and mutates one field; the shape of
// the error is checked by substring, not deep-matched, so the wording
// can evolve without every test needing an update.
func TestJWKSVerifier_Rejections(t *testing.T) {
	const (
		issuer   = "https://jk-api-gateway.fly.dev"
		audience = "holocron-broker"
	)
	ji := newJWKSTestIssuer(t, issuer, audience)
	otherKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("other key: %v", err)
	}

	tests := []struct {
		name    string
		token   func() []byte
		cred    func() auth.Credential
		wantErr string
	}{
		{
			name: "alg none",
			token: func() []byte {
				h := ji.happyHeader()
				h["alg"] = "none"
				return ji.sign(h, ji.happyClaims("svc"))
			},
			wantErr: "unsupported alg",
		},
		{
			name: "alg HS256 (confusion attack)",
			token: func() []byte {
				h := ji.happyHeader()
				h["alg"] = "HS256"
				return ji.sign(h, ji.happyClaims("svc"))
			},
			wantErr: "unsupported alg",
		},
		{
			name: "missing kid",
			token: func() []byte {
				h := ji.happyHeader()
				delete(h, "kid")
				return ji.sign(h, ji.happyClaims("svc"))
			},
			wantErr: "kid",
		},
		{
			name: "unknown kid",
			token: func() []byte {
				h := ji.happyHeader()
				h["kid"] = "unknown-key"
				return ji.sign(h, ji.happyClaims("svc"))
			},
			wantErr: "unknown kid",
		},
		{
			name: "signature by different key",
			token: func() []byte {
				return ji.signWithKey(otherKey, ji.happyHeader(), ji.happyClaims("svc"))
			},
			wantErr: "signature verification failed",
		},
		{
			name: "wrong issuer",
			token: func() []byte {
				c := ji.happyClaims("svc")
				c["iss"] = "https://evil.example.com"
				return ji.sign(ji.happyHeader(), c)
			},
			wantErr: "issuer",
		},
		{
			name: "wrong audience",
			token: func() []byte {
				c := ji.happyClaims("svc")
				c["aud"] = "some-other-service"
				return ji.sign(ji.happyHeader(), c)
			},
			wantErr: "audience",
		},
		{
			name: "expired",
			token: func() []byte {
				c := ji.happyClaims("svc")
				c["exp"] = time.Now().Add(-1 * time.Minute).Unix()
				return ji.sign(ji.happyHeader(), c)
			},
			wantErr: "expired",
		},
		{
			name: "missing exp",
			token: func() []byte {
				c := ji.happyClaims("svc")
				delete(c, "exp")
				return ji.sign(ji.happyHeader(), c)
			},
			wantErr: "exp",
		},
		{
			name: "malformed (not 3 segments)",
			token: func() []byte {
				return []byte("only.two")
			},
			wantErr: "malformed JWT",
		},
		{
			name: "oversized token",
			token: func() []byte {
				// 8193 bytes of dots — one over maxTokenBytes.
				buf := make([]byte, 8193)
				for i := range buf {
					buf[i] = '.'
				}
				return buf
			},
			wantErr: "exceeds maximum size",
		},
		{
			name: "non-JWT credential kind",
			cred: func() auth.Credential {
				return auth.Credential{Kind: auth.CredentialNone, Bytes: nil}
			},
			wantErr: "requires a JWT credential",
		},
		{
			name: "empty credential bytes",
			cred: func() auth.Credential {
				return auth.Credential{Kind: auth.CredentialJWT, Bytes: nil}
			},
			wantErr: "empty JWT",
		},
	}

	v, err := auth.NewJWKSVerifier(ji.jwksURL(), issuer, audience)
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Arrange
			var cred auth.Credential
			if tt.cred != nil {
				cred = tt.cred()
			} else {
				cred = auth.Credential{Kind: auth.CredentialJWT, Bytes: tt.token()}
			}

			// Act
			_, err := v.Verify(cred)

			// Assert
			if err == nil {
				t.Fatalf("Verify: expected error containing %q, got nil", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("Verify: error %q does not contain %q", err.Error(), tt.wantErr)
			}
		})
	}
}

func TestNewJWKSVerifier_RequiresNonEmptyArguments(t *testing.T) {
	// Arrange — cheap stub URL, never fetched because validation fails first.
	const stub = "http://127.0.0.1:1/jwks"

	// Act / Assert
	tests := []struct {
		name                       string
		url, issuer, audience, msg string
	}{
		{"missing url", "", "iss", "aud", "JWKS URL"},
		{"missing issuer", stub, "", "aud", "expected issuer"},
		{"missing audience", stub, "iss", "", "expected audience"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := auth.NewJWKSVerifier(tt.url, tt.issuer, tt.audience)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tt.msg)
			}
			if !strings.Contains(err.Error(), tt.msg) {
				t.Errorf("error %q does not contain %q", err.Error(), tt.msg)
			}
		})
	}
}

func TestJWKSVerifier_LazyRefreshOnUnknownKid(t *testing.T) {
	// Arrange — verifier bootstrapped against JWKS with kid=k1.
	const (
		issuer   = "https://jk-api-gateway.fly.dev"
		audience = "holocron-broker"
	)
	ji := newJWKSTestIssuer(t, issuer, audience)
	v, err := auth.NewJWKSVerifier(ji.jwksURL(), issuer, audience)
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	fetchesAfterConstruction := ji.fetchCount()

	// Rotate the issuer to a new key under kid=k2 before minting.
	ji.rotate("k2")
	token := ji.mint("svc-01", []string{"produce:events"}, time.Now().Add(5*time.Minute))

	// Act — the verifier has not seen k2 before; it must refresh the
	// JWKS, discover the new key, and accept the token.
	p, err := v.Verify(auth.Credential{Kind: auth.CredentialJWT, Bytes: token})

	// Assert
	if err != nil {
		t.Fatalf("Verify (after rotation): %v", err)
	}
	if p.Subject != "svc-01" {
		t.Errorf("Subject = %q, want svc-01", p.Subject)
	}
	if ji.fetchCount() <= fetchesAfterConstruction {
		t.Errorf("expected a refresh fetch; fetches went %d -> %d",
			fetchesAfterConstruction, ji.fetchCount())
	}
}

func TestJWKSVerifier_CooldownSuppressesThrashOnGarbageKid(t *testing.T) {
	// Arrange — verifier bootstrapped; JWKS has one key (k1).
	const (
		issuer   = "https://jk-api-gateway.fly.dev"
		audience = "holocron-broker"
	)
	ji := newJWKSTestIssuer(t, issuer, audience)
	v, err := auth.NewJWKSVerifier(ji.jwksURL(), issuer, audience)
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	initialFetches := ji.fetchCount()

	// Act — ten tokens with different unknown kids in rapid succession.
	for i := 0; i < 10; i++ {
		h := ji.happyHeader()
		h["kid"] = fmt.Sprintf("garbage-%d", i)
		token := ji.sign(h, ji.happyClaims("svc"))
		_, _ = v.Verify(auth.Credential{Kind: auth.CredentialJWT, Bytes: token})
	}

	// Assert — at most one refresh happens within the cooldown window.
	extra := ji.fetchCount() - initialFetches
	if extra > 1 {
		t.Errorf("cooldown violated: 10 garbage-kid verifies caused %d refreshes, want <= 1", extra)
	}
}

func TestNewJWKSVerifier_FetchFailureFailsClosed(t *testing.T) {
	// Arrange — a URL that will refuse connections.
	v, err := auth.NewJWKSVerifier("http://127.0.0.1:1/jwks", "iss", "aud")

	// Assert
	if err == nil {
		t.Fatalf("expected error when JWKS endpoint unreachable, got verifier %v", v)
	}
	if !strings.Contains(err.Error(), "initial JWKS fetch") {
		t.Errorf("error %q does not identify the fetch step", err.Error())
	}
}

func TestNewJWKSVerifier_InitialFetchRetriesOnTransientFailure(t *testing.T) {
	// Arrange — an issuer that 500s the first two attempts and serves
	// a valid JWKS on the third. Simulates the Fly cold-start case:
	// jk-auth-server is suspended, responds slowly or with an error
	// on the first poke, and is warm by the next attempt. A single-
	// attempt NewJWKSVerifier crashes the daemon and lets Fly
	// auto-restart cover; retrying absorbs the transient inline.
	const (
		issuer   = "https://jk-api-gateway.fly.dev"
		audience = "holocron-broker"
	)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}

	var attempts int
	var mu sync.Mutex
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/jwks.json", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		attempts++
		current := attempts
		mu.Unlock()

		if current < 3 {
			http.Error(w, "warming up", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]any{{
				"kty": "RSA",
				"kid": "k1",
				"use": "sig",
				"alg": "RS256",
				"n":   base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
				"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
			}},
		})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	// Act
	v, err := auth.NewJWKSVerifier(srv.URL+"/.well-known/jwks.json", issuer, audience)

	// Assert
	if err != nil {
		t.Fatalf("NewJWKSVerifier: expected success after transient failures, got %v", err)
	}
	if v == nil {
		t.Fatal("NewJWKSVerifier returned nil verifier")
	}
	mu.Lock()
	got := attempts
	mu.Unlock()
	if got != 3 {
		t.Errorf("fake issuer saw %d fetch attempts, want 3 (two failures + one success)", got)
	}
}

func TestNewJWKSVerifier_InitialFetchGivesUpAfterBoundedAttempts(t *testing.T) {
	// Arrange — an issuer that always 500s. The verifier must attempt
	// a bounded number of times and then fail; it cannot loop forever.
	const (
		issuer   = "https://jk-api-gateway.fly.dev"
		audience = "holocron-broker"
	)

	var attempts int
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		attempts++
		mu.Unlock()
		http.Error(w, "never ready", http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)

	// Act
	_, err := auth.NewJWKSVerifier(srv.URL+"/.well-known/jwks.json", issuer, audience)

	// Assert
	if err == nil {
		t.Fatal("expected error when every attempt fails")
	}
	if !strings.Contains(err.Error(), "initial JWKS fetch") {
		t.Errorf("error %q does not identify the fetch step", err)
	}
	mu.Lock()
	got := attempts
	mu.Unlock()
	if got < 2 || got > 5 {
		t.Errorf("bounded retry fired %d times, want between 2 and 5", got)
	}
}

func TestJWKSVerifier_DenyList_RejectsDenylistedSubject(t *testing.T) {
	// Arrange — a valid signature, valid iss/aud/exp, but the sub
	// is on the denylist. The verifier must reject the token after
	// signature verification succeeds (not before), so a leaked
	// token for a known-compromised subject cannot be used even
	// before its exp expires.
	const (
		issuer   = "https://jk-api-gateway.fly.dev"
		audience = "holocron-broker"
	)
	ji := newJWKSTestIssuer(t, issuer, audience)

	deny := auth.NewMemoryDenyList("compromised-svc")
	v, err := auth.NewJWKSVerifier(
		ji.jwksURL(), issuer, audience,
		auth.WithJWKSDenyList(deny),
	)
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}

	token := ji.mint("compromised-svc", []string{"produce:events"}, time.Now().Add(5*time.Minute))

	// Act
	_, err = v.Verify(auth.Credential{Kind: auth.CredentialJWT, Bytes: token})

	// Assert
	if err == nil {
		t.Fatal("expected denied error for subject on denylist, got nil")
	}
	if !strings.Contains(err.Error(), "denied") {
		t.Errorf("error %q does not identify the denylist rejection", err)
	}
	if !strings.Contains(err.Error(), "compromised-svc") {
		t.Errorf("error %q does not name the denied subject", err)
	}
}

func TestJWKSVerifier_DenyList_AcceptsSubjectNotOnList(t *testing.T) {
	// Arrange — a denylist is installed, but the token's sub is not
	// on it. The verifier behaves exactly as if no denylist were
	// configured (regression check: installing a denylist must not
	// deny-by-default).
	const (
		issuer   = "https://jk-api-gateway.fly.dev"
		audience = "holocron-broker"
	)
	ji := newJWKSTestIssuer(t, issuer, audience)

	deny := auth.NewMemoryDenyList("some-other-svc")
	v, err := auth.NewJWKSVerifier(
		ji.jwksURL(), issuer, audience,
		auth.WithJWKSDenyList(deny),
	)
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}

	token := ji.mint("billing-svc", []string{"produce:events"}, time.Now().Add(5*time.Minute))

	// Act
	p, err := v.Verify(auth.Credential{Kind: auth.CredentialJWT, Bytes: token})

	// Assert
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if p.Subject != "billing-svc" {
		t.Errorf("Subject = %q, want billing-svc", p.Subject)
	}
}

func TestJWKSVerifier_DenyList_SIGHUPReloadReflected(t *testing.T) {
	// Arrange — the denylist is consulted on every Verify (not
	// snapshotted at construction), so SIGHUP reload of the daemon's
	// denylist flows through to in-flight verifiers.
	const (
		issuer   = "https://jk-api-gateway.fly.dev"
		audience = "holocron-broker"
	)
	ji := newJWKSTestIssuer(t, issuer, audience)

	deny := auth.NewMemoryDenyList()
	v, err := auth.NewJWKSVerifier(
		ji.jwksURL(), issuer, audience,
		auth.WithJWKSDenyList(deny),
	)
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}

	token := ji.mint("rolling-svc", []string{"produce:events"}, time.Now().Add(5*time.Minute))
	if _, err := v.Verify(auth.Credential{Kind: auth.CredentialJWT, Bytes: token}); err != nil {
		t.Fatalf("Verify (pre-deny): %v", err)
	}

	// Act — flip the denylist as SIGHUP reload would.
	deny.Set([]string{"rolling-svc"})

	// Assert — the same verifier instance now rejects.
	_, err = v.Verify(auth.Credential{Kind: auth.CredentialJWT, Bytes: token})
	if err == nil {
		t.Fatal("expected denied error after denylist flip, got nil")
	}
	if !strings.Contains(err.Error(), "denied") {
		t.Errorf("error %q does not identify the denylist rejection", err)
	}
}

func TestJWKSVerifier_AccountClaim_PopulatesPrincipalAccount(t *testing.T) {
	// Arrange — external issuers don't emit `holocron.account` but
	// typically have some tenant-identifying claim (`org_id`,
	// `tenant`, `accountId`). The operator picks the claim name;
	// the verifier projects its string value onto Principal.Account,
	// which is what the broker's multi-tenancy enforcement reads.
	const (
		issuer   = "https://jk-api-gateway.fly.dev"
		audience = "holocron-broker"
	)
	ji := newJWKSTestIssuer(t, issuer, audience)
	v, err := auth.NewJWKSVerifier(
		ji.jwksURL(), issuer, audience,
		auth.WithJWKSAccountClaim("tenant"),
	)
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}

	claims := ji.happyClaims("svc-01")
	claims["tenant"] = "acme-corp"
	token := ji.sign(ji.happyHeader(), claims)

	// Act
	p, err := v.Verify(auth.Credential{Kind: auth.CredentialJWT, Bytes: token})

	// Assert
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if p.Account != "acme-corp" {
		t.Errorf("Account = %q, want acme-corp", p.Account)
	}
	if p.Subject != "svc-01" {
		t.Errorf("Subject = %q, want svc-01 (unchanged)", p.Subject)
	}
}

func TestJWKSVerifier_AccountClaim_AbsentClaimLeavesAccountEmpty(t *testing.T) {
	// Arrange — the account-claim option is configured, but the
	// token doesn't carry that claim. Policy: silent empty rather
	// than hard rejection, because the operator may legitimately
	// want unaccounted machine-to-machine tokens alongside
	// tenant-scoped ones (e.g. a shared-admin surface).
	const (
		issuer   = "https://jk-api-gateway.fly.dev"
		audience = "holocron-broker"
	)
	ji := newJWKSTestIssuer(t, issuer, audience)
	v, err := auth.NewJWKSVerifier(
		ji.jwksURL(), issuer, audience,
		auth.WithJWKSAccountClaim("tenant"),
	)
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	token := ji.mint("svc-01", nil, time.Now().Add(5*time.Minute))

	// Act
	p, err := v.Verify(auth.Credential{Kind: auth.CredentialJWT, Bytes: token})

	// Assert
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if p.Account != "" {
		t.Errorf("Account = %q, want empty (claim absent)", p.Account)
	}
}

func TestJWKSVerifier_AccountClaim_NonStringClaimRejected(t *testing.T) {
	// Arrange — an issuer bug or misconfiguration sends a non-string
	// value for the account claim. Fail loudly so the operator sees
	// the shape mismatch rather than silently falling back to empty
	// account (which bypasses tenant enforcement).
	const (
		issuer   = "https://jk-api-gateway.fly.dev"
		audience = "holocron-broker"
	)
	ji := newJWKSTestIssuer(t, issuer, audience)
	v, err := auth.NewJWKSVerifier(
		ji.jwksURL(), issuer, audience,
		auth.WithJWKSAccountClaim("tenant"),
	)
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}

	claims := ji.happyClaims("svc-01")
	claims["tenant"] = 42 // number, not string
	token := ji.sign(ji.happyHeader(), claims)

	// Act
	_, err = v.Verify(auth.Credential{Kind: auth.CredentialJWT, Bytes: token})

	// Assert
	if err == nil {
		t.Fatal("expected error for non-string account claim")
	}
	if !strings.Contains(err.Error(), "account claim") {
		t.Errorf("error %q does not identify the account-claim shape mismatch", err)
	}
}

func TestJWKSVerifier_AccountClaim_UnsetLeavesAccountEmpty(t *testing.T) {
	// Arrange — regression: when no WithJWKSAccountClaim option is
	// supplied, the verifier never looks at any tenant claim and
	// returns empty Account exactly as it did before this feature
	// landed. External-OIDC deployments that don't want tenant
	// scoping see no behavior change.
	const (
		issuer   = "https://jk-api-gateway.fly.dev"
		audience = "holocron-broker"
	)
	ji := newJWKSTestIssuer(t, issuer, audience)
	v, err := auth.NewJWKSVerifier(ji.jwksURL(), issuer, audience)
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}

	claims := ji.happyClaims("svc-01")
	claims["tenant"] = "acme-corp" // present on the token but not consulted
	token := ji.sign(ji.happyHeader(), claims)

	// Act
	p, err := v.Verify(auth.Credential{Kind: auth.CredentialJWT, Bytes: token})

	// Assert
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if p.Account != "" {
		t.Errorf("Account = %q, want empty (feature not opted into)", p.Account)
	}
}
