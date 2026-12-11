package auth

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"
)

// JWKSVerifier verifies RS256 JWTs whose signing key is published via
// a JSON Web Key Set (RFC 7517) at a remote HTTPS endpoint — the
// standard way an external OpenID-Connect / OAuth-2 authorization
// server (identity-platform-go's auth-server, Auth0, Keycloak, Google
// Identity Platform, …) advertises its public keys.
//
// The keyset is fetched once at construction and cached in-process.
// Verify is synchronous: on a cache hit the hot path is pure CPU; on
// an unknown kid the verifier performs at most one JWKS refresh per
// jwksRefreshCooldown (even on failure) so an attacker sending garbage
// kids cannot amplify into traffic against the JWKS endpoint. Every
// token must carry a kid header; every valid claim set must present
// iss equal to the configured issuer and an aud list containing the
// configured audience. RS256 is the only accepted algorithm — the
// "alg: none" and HS256-confusion attack vectors are closed by
// construction.
type JWKSVerifier struct {
	jwksURL      string
	issuer       string
	audience     string
	client       *http.Client
	denylist     DenyList
	accountClaim string

	mu          sync.RWMutex
	keys        map[string]*rsa.PublicKey
	lastRefresh time.Time
}

// jwksFetchTimeout bounds every outbound HTTP call made by the
// verifier. OWASP A06 / A10 — unbounded I/O at a trust boundary.
const jwksFetchTimeout = 5 * time.Second

// jwksRefreshCooldown caps the rate at which a Verify can trigger a
// JWKS refresh in response to an unknown kid. Set below real-world
// key-rotation windows (identity-platform-go rotates on hour-scale)
// but well above legitimate burst traffic so a mid-rotation deploy
// catches the new key quickly without turning each garbage-kid token
// into an outbound HTTP call.
const jwksRefreshCooldown = 10 * time.Second

// jwksInitialRetryAttempts bounds the retry loop around the first
// JWKS fetch at construction. Set so a cold issuer (e.g. a Fly app
// with auto_stop_machines=stop that is suspended when the broker
// boots) has time to wake and respond, bounded against a stuck
// issuer wedging broker startup. OWASP A10 — no unbounded recovery
// loop on external dependency.
const jwksInitialRetryAttempts = 3

// jwksInitialRetryBackoff is the base backoff between retry attempts
// at construction. The 5s per-attempt HTTP timeout already gives the
// cold issuer time to warm up; this backoff is a brief yield so a
// just-failed attempt doesn't hammer the issuer with a reconnect
// before its own listener loop has had a slice. Scales linearly with
// attempt number so attempt N waits N*backoff; total worst-case wait
// (fail × jwksInitialRetryAttempts) is bounded and small.
const jwksInitialRetryBackoff = 100 * time.Millisecond

// JWKSVerifierOption configures NewJWKSVerifier.
type JWKSVerifierOption func(*JWKSVerifier)

// WithJWKSDenyList attaches a subject denylist to the JWKS verifier.
// Named distinctly from Ed25519's WithDenyList so call sites that
// mix verifier constructions don't accidentally compile with the
// wrong option type. The verifier consults the list on every Verify,
// so the daemon's SIGHUP-reload path propagates without a rebuild.
func WithJWKSDenyList(d DenyList) JWKSVerifierOption {
	return func(v *JWKSVerifier) { v.denylist = d }
}

// WithJWKSAccountClaim configures a named JWT claim whose string
// value is projected onto Principal.Account. External OIDC issuers
// don't emit `holocron.account`; operators typically map an issuer-
// side claim (`tenant`, `org_id`, `accountId`, …) onto the broker's
// tenant concept. Empty name = no projection (default).
//
// If the claim is present but not a JSON string, Verify rejects the
// token rather than silently defaulting to empty account — a shape
// mismatch would otherwise bypass multi-tenancy enforcement.
func WithJWKSAccountClaim(name string) JWKSVerifierOption {
	return func(v *JWKSVerifier) { v.accountClaim = name }
}

// NewJWKSVerifier returns a verifier that accepts RS256 tokens signed
// by any key currently published at jwksURL. Tokens whose iss does
// not equal expectedIssuer or whose aud does not contain
// expectedAudience are rejected regardless of signature validity.
func NewJWKSVerifier(jwksURL, expectedIssuer, expectedAudience string, opts ...JWKSVerifierOption) (*JWKSVerifier, error) {
	if jwksURL == "" {
		return nil, errors.New("auth: JWKSVerifier requires a non-empty JWKS URL")
	}
	if expectedIssuer == "" {
		return nil, errors.New("auth: JWKSVerifier requires a non-empty expected issuer")
	}
	if expectedAudience == "" {
		return nil, errors.New("auth: JWKSVerifier requires a non-empty expected audience")
	}
	v := &JWKSVerifier{
		jwksURL:  jwksURL,
		issuer:   expectedIssuer,
		audience: expectedAudience,
		client:   &http.Client{Timeout: jwksFetchTimeout},
		keys:     make(map[string]*rsa.PublicKey),
	}
	for _, opt := range opts {
		opt(v)
	}
	keys, err := v.fetchKeysWithRetry(context.Background())
	if err != nil {
		return nil, fmt.Errorf("auth: initial JWKS fetch: %w", err)
	}
	v.keys = keys
	// lastRefresh stays at its zero value — the cooldown throttles
	// refreshes after the first unknown-kid, not from broker startup.
	return v, nil
}

// fetchKeysWithRetry absorbs transient failures on the initial fetch
// (Fly cold starts, DNS flakes, in-flight issuer rolling restart)
// by retrying up to jwksInitialRetryAttempts times with a small
// linear backoff between attempts. The lazy-refresh path invoked
// from Verify stays single-attempt — that path is already gated by
// jwksRefreshCooldown and runs at RPC time, where a stalled refresh
// would compound latency for every caller.
func (v *JWKSVerifier) fetchKeysWithRetry(ctx context.Context) (map[string]*rsa.PublicKey, error) {
	var lastErr error
	for attempt := 1; attempt <= jwksInitialRetryAttempts; attempt++ {
		keys, err := v.fetchKeys(ctx)
		if err == nil {
			return keys, nil
		}
		lastErr = err
		if attempt == jwksInitialRetryAttempts {
			break
		}
		// Linear backoff keyed on attempt number, cancellable via
		// ctx — a parent timeout cuts the retry loop short without
		// waiting out the last sleep.
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(attempt) * jwksInitialRetryBackoff):
		}
	}
	return nil, lastErr
}

// jwkDocument is the subset of RFC 7517 Holocron reads. Non-RSA
// entries and entries flagged for encryption use are skipped.
type jwkDocument struct {
	Keys []jwk `json:"keys"`
}

type jwk struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
}

// refresh fetches the JWKS and, on success, atomically swaps the
// verifier's keyset. lastRefresh is stamped in both success and
// failure cases so a failing JWKS endpoint cannot be used to amplify
// garbage-kid traffic into a flood of outbound requests.
func (v *JWKSVerifier) refresh(ctx context.Context) error {
	keys, err := v.fetchKeys(ctx)

	v.mu.Lock()
	v.lastRefresh = time.Now()
	if err == nil {
		v.keys = keys
	}
	v.mu.Unlock()

	return err
}

// fetchKeys performs the HTTP GET and decode without holding the
// verifier's lock. All blocking I/O is isolated here.
func (v *JWKSVerifier) fetchKeys(ctx context.Context) (map[string]*rsa.PublicKey, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.jwksURL, nil)
	if err != nil {
		return nil, fmt.Errorf("auth: new JWKS request: %w", err)
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("auth: fetch JWKS %s: %w", v.jwksURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("auth: fetch JWKS %s: status %d", v.jwksURL, resp.StatusCode)
	}
	var doc jwkDocument
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		return nil, fmt.Errorf("auth: decode JWKS: %w", err)
	}

	keys := make(map[string]*rsa.PublicKey, len(doc.Keys))
	for _, k := range doc.Keys {
		if k.Kty != "RSA" || k.Kid == "" {
			continue
		}
		if k.Alg != "" && k.Alg != "RS256" {
			continue
		}
		if k.Use != "" && k.Use != "sig" {
			continue
		}
		pub, err := jwkToRSAPublicKey(k)
		if err != nil {
			continue
		}
		keys[k.Kid] = pub
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("auth: JWKS %s contained no usable RS256 keys", v.jwksURL)
	}
	return keys, nil
}

// jwkToRSAPublicKey decodes a JWK's base64url modulus and exponent
// into a crypto/rsa public key. Rejects empty / malformed values.
func jwkToRSAPublicKey(k jwk) (*rsa.PublicKey, error) {
	nBytes, err := base64.RawURLEncoding.DecodeString(k.N)
	if err != nil {
		return nil, fmt.Errorf("decode n: %w", err)
	}
	eBytes, err := base64.RawURLEncoding.DecodeString(k.E)
	if err != nil {
		return nil, fmt.Errorf("decode e: %w", err)
	}
	if len(nBytes) == 0 || len(eBytes) == 0 {
		return nil, errors.New("empty modulus or exponent")
	}
	e := new(big.Int).SetBytes(eBytes)
	if !e.IsInt64() || e.Int64() <= 0 {
		return nil, errors.New("exponent out of range")
	}
	return &rsa.PublicKey{N: new(big.Int).SetBytes(nBytes), E: int(e.Int64())}, nil
}

// Verify implements TokenVerifier.
func (v *JWKSVerifier) Verify(cred Credential) (Principal, error) {
	if cred.Kind != CredentialJWT {
		return Principal{}, fmt.Errorf("auth: JWKSVerifier requires a JWT credential, got kind %d", cred.Kind)
	}
	if len(cred.Bytes) == 0 {
		return Principal{}, errors.New("auth: empty JWT credential")
	}
	if len(cred.Bytes) > maxTokenBytes {
		return Principal{}, fmt.Errorf("auth: JWT exceeds maximum size (%d > %d bytes)", len(cred.Bytes), maxTokenBytes)
	}

	parts := strings.Split(string(cred.Bytes), ".")
	if len(parts) != 3 {
		return Principal{}, fmt.Errorf("auth: malformed JWT (expected 3 segments, got %d)", len(parts))
	}
	enc := base64.RawURLEncoding

	headerJSON, err := enc.DecodeString(parts[0])
	if err != nil {
		return Principal{}, fmt.Errorf("auth: decode header: %w", err)
	}
	var header struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
		Typ string `json:"typ"`
	}
	if err := json.Unmarshal(headerJSON, &header); err != nil {
		return Principal{}, fmt.Errorf("auth: parse header: %w", err)
	}
	if header.Alg != "RS256" {
		return Principal{}, fmt.Errorf("auth: unsupported alg %q (only RS256 accepted)", header.Alg)
	}
	if header.Kid == "" {
		return Principal{}, errors.New("auth: JWT missing required kid header")
	}

	v.mu.RLock()
	pub, ok := v.keys[header.Kid]
	last := v.lastRefresh
	v.mu.RUnlock()
	if !ok {
		if time.Since(last) < jwksRefreshCooldown {
			return Principal{}, fmt.Errorf("auth: unknown kid %q", header.Kid)
		}
		if err := v.refresh(context.Background()); err != nil {
			return Principal{}, fmt.Errorf("auth: refresh JWKS on unknown kid %q: %w", header.Kid, err)
		}
		v.mu.RLock()
		pub, ok = v.keys[header.Kid]
		v.mu.RUnlock()
		if !ok {
			return Principal{}, fmt.Errorf("auth: unknown kid %q (after refresh)", header.Kid)
		}
	}

	sig, err := enc.DecodeString(parts[2])
	if err != nil {
		return Principal{}, fmt.Errorf("auth: decode signature: %w", err)
	}
	signingInput := parts[0] + "." + parts[1]
	sum := sha256.Sum256([]byte(signingInput))
	if err := rsa.VerifyPKCS1v15(pub, crypto.SHA256, sum[:], sig); err != nil {
		return Principal{}, fmt.Errorf("auth: signature verification failed: %w", err)
	}

	payloadJSON, err := enc.DecodeString(parts[1])
	if err != nil {
		return Principal{}, fmt.Errorf("auth: decode payload: %w", err)
	}
	var claims oidcClaims
	if err := json.Unmarshal(payloadJSON, &claims); err != nil {
		return Principal{}, fmt.Errorf("auth: parse claims: %w", err)
	}
	if claims.Issuer != v.issuer {
		return Principal{}, fmt.Errorf("auth: token issuer %q does not match expected %q", claims.Issuer, v.issuer)
	}
	if !audienceContains(claims.Audience, v.audience) {
		return Principal{}, fmt.Errorf("auth: token audience does not contain %q", v.audience)
	}
	if claims.Expires == 0 {
		return Principal{}, errors.New("auth: JWT missing required exp claim")
	}
	if time.Now().Unix() > claims.Expires {
		return Principal{}, errors.New("auth: token expired")
	}
	if v.denylist != nil && v.denylist.Contains(claims.Subject) {
		return Principal{}, fmt.Errorf("auth: subject %q is denied", claims.Subject)
	}

	account, err := v.extractAccountClaim(payloadJSON)
	if err != nil {
		return Principal{}, err
	}

	return Principal{
		Subject: claims.Subject,
		Account: account,
		Scopes:  splitScope(claims.Scope),
		Source:  SourceJWT,
	}, nil
}

// extractAccountClaim re-parses the payload as a dynamic map to look
// up the operator-configured account claim. Returns empty string
// when the feature is off (accountClaim == "") or when the claim is
// absent — both are legitimate operational modes. Returns an error
// only when the claim is present with a non-string value, which is
// an issuer bug the operator should see immediately.
func (v *JWKSVerifier) extractAccountClaim(payloadJSON []byte) (string, error) {
	if v.accountClaim == "" {
		return "", nil
	}
	var raw map[string]any
	if err := json.Unmarshal(payloadJSON, &raw); err != nil {
		return "", fmt.Errorf("auth: parse payload for account claim: %w", err)
	}
	val, ok := raw[v.accountClaim]
	if !ok {
		return "", nil
	}
	s, ok := val.(string)
	if !ok {
		return "", fmt.Errorf("auth: account claim %q must be a string, got %T", v.accountClaim, val)
	}
	return s, nil
}

// oidcClaims is the subset of RFC 9068's JWT-profile claim set
// Holocron reads. aud is either a single string or an array of
// strings (RFC 7519 §4.1.3) — audienceList unmarshals both.
type oidcClaims struct {
	Subject   string       `json:"sub"`
	Issuer    string       `json:"iss"`
	Audience  audienceList `json:"aud"`
	Scope     string       `json:"scope"`
	Expires   int64        `json:"exp"`
	NotBefore int64        `json:"nbf,omitempty"`
}

// audienceList unmarshals both "aud":"x" and "aud":["x","y"].
type audienceList []string

func (a *audienceList) UnmarshalJSON(b []byte) error {
	if len(b) == 0 || string(b) == "null" {
		return nil
	}
	if b[0] == '[' {
		var ss []string
		if err := json.Unmarshal(b, &ss); err != nil {
			return err
		}
		*a = ss
		return nil
	}
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	*a = []string{s}
	return nil
}

func audienceContains(aud audienceList, want string) bool {
	for _, a := range aud {
		if a == want {
			return true
		}
	}
	return false
}

// splitScope turns an RFC 8693 space-delimited scope string into the
// Principal.Scopes slice. Empty input returns a nil slice so callers
// can distinguish "no scopes" from "one empty scope".
func splitScope(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Fields(s)
}
