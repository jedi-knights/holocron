// jwks.go hosts the JWKS KeySource the composition root wires into
// portalauth.Config. Deliberately standalone from the broker's
// internal/auth JWKSVerifier — that one returns a Principal keyed
// on the broker's wire-protocol auth model; the portal path wants
// only a kid → *rsa.PublicKey lookup.
//
// Design matches cutline's internal/platform/authmw/jwks.go at the
// contract level (same TTL model, same unknown-kid refresh cooldown)
// but without the metrics + singleflight surface — the portal path
// has one handler, low concurrency, and no OTel wiring at this
// pre-receive layer.
package portalauth

import (
	"context"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"sync"
	"time"

	"github.com/jedi-knights/go-platform/jwtutil"
)

// defaultJWKSHTTPTimeout bounds one upstream fetch. A JWKS document
// is small; a tight timeout keeps a stalled issuer from holding up
// the broker's startup.
const defaultJWKSHTTPTimeout = 10 * time.Second

// defaultRefreshCooldown rate-limits the out-of-cycle refresh
// triggered by a cache miss on an unknown kid. Without the window a
// bad actor could amplify garbage-kid tokens into DOS of the JWKS
// endpoint.
const defaultRefreshCooldown = 5 * time.Second

// JWKSOption configures NewJWKSKeySource at construction time.
type JWKSOption func(*jwksOptions)

type jwksOptions struct {
	httpClient      *http.Client
	refreshCooldown time.Duration
}

// WithJWKSHTTPClient overrides the default *http.Client. Tests pass
// an httptest.Server-rooted client; production uses the default.
func WithJWKSHTTPClient(c *http.Client) JWKSOption {
	return func(o *jwksOptions) { o.httpClient = c }
}

// WithJWKSRefreshCooldown overrides defaultRefreshCooldown. Tests
// pass 0 to let every miss refresh immediately; production uses the
// default.
func WithJWKSRefreshCooldown(d time.Duration) JWKSOption {
	return func(o *jwksOptions) { o.refreshCooldown = d }
}

// NewJWKSKeySource returns a KeySource that fetches JWKS from url
// and caches the result. The initial fetch runs synchronously so
// that startup fails loud when the issuer is unreachable (cannot
// gate a /internal/provision route if we have never seen a key).
//
// Subsequent lookups hit the cache; an unknown kid triggers at most
// one refresh per refreshCooldown so the broker never hammers the
// JWKS endpoint.
func NewJWKSKeySource(url string, ttl time.Duration, opts ...JWKSOption) (jwtutil.KeySource, error) {
	if url == "" {
		return nil, errors.New("portalauth: JWKS URL is required")
	}
	o := jwksOptions{
		httpClient:      &http.Client{Timeout: defaultJWKSHTTPTimeout},
		refreshCooldown: defaultRefreshCooldown,
	}
	for _, opt := range opts {
		opt(&o)
	}
	cache := &jwksCache{
		url:             url,
		ttl:             ttl,
		httpClient:      o.httpClient,
		refreshCooldown: o.refreshCooldown,
	}
	if err := cache.refresh(context.Background()); err != nil {
		return nil, fmt.Errorf("portalauth: initial JWKS fetch: %w", err)
	}
	return cache.keySource, nil
}

// jwksCache holds the refreshed keyset + state the KeySource reads.
type jwksCache struct {
	url             string
	ttl             time.Duration
	httpClient      *http.Client
	refreshCooldown time.Duration

	mu            sync.RWMutex
	keys          map[string]*rsa.PublicKey
	fetchedAt     time.Time
	lastColdRetry time.Time
}

// keySource is the jwtutil.KeySource closure the cache produces.
// On a miss it triggers a bounded refresh; on a hit it returns the
// cached key.
func (c *jwksCache) keySource(ctx context.Context, kid string) (*rsa.PublicKey, error) {
	if key := c.get(kid); key != nil {
		return key, nil
	}
	if c.tryColdRetry() {
		_ = c.refresh(ctx)
	}
	if key := c.get(kid); key != nil {
		return key, nil
	}
	return nil, fmt.Errorf("portalauth: unknown kid %q", kid)
}

// get returns the cached key for kid, or nil when absent. Separate
// so the RLock path stays short.
func (c *jwksCache) get(kid string) *rsa.PublicKey {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.keys[kid]
}

// tryColdRetry reports whether a cold-cache retry is permitted — once
// per refreshCooldown. Updates lastColdRetry to now when it returns
// true so the next unknown-kid call cannot re-fetch immediately.
func (c *jwksCache) tryColdRetry() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if c.refreshCooldown > 0 && now.Sub(c.lastColdRetry) < c.refreshCooldown {
		return false
	}
	c.lastColdRetry = now
	return true
}

// refresh fetches the JWKS and replaces the key map. A timeout is
// derived from the http.Client; we only check for ctx cancellation
// on the request itself.
func (c *jwksCache) refresh(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url, nil)
	if err != nil {
		return fmt.Errorf("new request: %w", err)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("fetch JWKS: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("JWKS fetch: status %s", resp.Status)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("JWKS read body: %w", err)
	}
	keys, err := parseJWKS(body)
	if err != nil {
		return fmt.Errorf("JWKS parse: %w", err)
	}
	c.mu.Lock()
	c.keys = keys
	c.fetchedAt = time.Now()
	c.mu.Unlock()
	return nil
}

// jwkSet / jwkEntry are the RFC 7517 projection the JWKS endpoint
// returns. Only the fields portal auth needs: kty, kid, n, e, use.
type jwkSet struct {
	Keys []jwkEntry `json:"keys"`
}

type jwkEntry struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	N   string `json:"n"`
	E   string `json:"e"`
	Use string `json:"use"`
}

// parseJWKS decodes the RFC 7517 payload and projects each RSA
// key into *rsa.PublicKey. Non-RSA keys are silently skipped — a
// JWKS can legitimately carry EC keys for other consumers.
func parseJWKS(body []byte) (map[string]*rsa.PublicKey, error) {
	var set jwkSet
	if err := json.Unmarshal(body, &set); err != nil {
		return nil, fmt.Errorf("decode JWKS: %w", err)
	}
	out := make(map[string]*rsa.PublicKey, len(set.Keys))
	for _, k := range set.Keys {
		if k.Kty != "RSA" {
			continue
		}
		if k.Kid == "" {
			continue
		}
		pub, err := jwkEntryToRSA(k)
		if err != nil {
			return nil, fmt.Errorf("JWK %q: %w", k.Kid, err)
		}
		out[k.Kid] = pub
	}
	if len(out) == 0 {
		return nil, errors.New("JWKS contains no usable RSA keys")
	}
	return out, nil
}

// jwkEntryToRSA projects one RFC 7517 RSA entry into *rsa.PublicKey.
// Both the modulus (n) and exponent (e) are base64url-encoded without
// padding (RFC 7518).
func jwkEntryToRSA(k jwkEntry) (*rsa.PublicKey, error) {
	n, err := base64.RawURLEncoding.DecodeString(k.N)
	if err != nil {
		return nil, fmt.Errorf("decode n: %w", err)
	}
	e, err := base64.RawURLEncoding.DecodeString(k.E)
	if err != nil {
		return nil, fmt.Errorf("decode e: %w", err)
	}
	// Build a big.Int for the exponent. Standard 65537 (0x010001)
	// decodes to {0x01, 0x00, 0x01} = three bytes; big.Int handles
	// any length.
	exp := new(big.Int).SetBytes(e)
	if !exp.IsInt64() {
		return nil, errors.New("exponent exceeds int64")
	}
	return &rsa.PublicKey{N: new(big.Int).SetBytes(n), E: int(exp.Int64())}, nil
}
