// Package oidc implements an sdk.CredentialSource that fetches
// RS256-signed access tokens from an OAuth 2.0 / OpenID Connect
// authorization server using the client_credentials grant
// (RFC 6749 §4.4) with the RFC 8707 resource indicator.
//
// It's the client-side counterpart to the broker's RS256 JWKS
// verifier: whatever the broker's --auth-expected-audience is,
// the caller passes that value as Resource here, and the issuer
// stamps it onto the token's aud claim. A single long-lived
// Source caches the current token and refreshes it transparently
// as `exp` approaches; callers wire it into the SDK transport
// once via holocronnet.WithCredentialSource and forget it.
//
// Example wiring against a jk-auth-server deployment:
//
//	src, err := oidc.NewSource(oidc.Options{
//	    TokenURL:     "https://jk-auth-server.fly.dev/oauth/token",
//	    ClientID:     os.Getenv("HOLOCRON_OAUTH_CLIENT_ID"),
//	    ClientSecret: os.Getenv("HOLOCRON_OAUTH_CLIENT_SECRET"),
//	    Resource:     "https://jk-holocron.internal",
//	    Scopes:       []string{"produce:events", "consume:orders"},
//	})
//	if err != nil { log.Fatal(err) }
//
//	tr, _ := holocronnet.Dial("jk-holocron.internal:9092",
//	    holocronnet.WithCredentialSource(src),
//	)
package oidc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/jedi-knights/holocron/sdk"
)

// Options configures a Source. TokenURL, ClientID, and ClientSecret
// are required; every other field is optional.
type Options struct {
	// TokenURL is the full URL of the authorization server's token
	// endpoint, e.g. https://auth.example.com/oauth/token.
	TokenURL string

	// ClientID and ClientSecret are the OAuth credentials for the
	// confidential client registered with the authorization server.
	ClientID     string
	ClientSecret string

	// Resource is the RFC 8707 resource indicator — the absolute URI
	// identifying this broker. The issuer copies it onto the token's
	// aud claim (per the identity-platform-go ADR-0030 wiring). Must
	// match the broker's --auth-expected-audience exactly. Empty is
	// permitted but then the token's aud falls back to the issuer's
	// deployment-wide default, which typically means the broker
	// rejects the token.
	Resource string

	// Scopes are OAuth scopes requested on every token issuance; the
	// issuer may narrow the set. Space-joined into the `scope` form
	// parameter.
	Scopes []string

	// HTTPClient makes outbound requests to TokenURL. Defaults to
	// &http.Client{Timeout: 10s}.
	HTTPClient *http.Client
}

// tokenFetchTimeout bounds the HTTP call to the token endpoint when
// the caller supplies no HTTPClient. OWASP A06 / A10 — unbounded I/O
// at a trust boundary.
const tokenFetchTimeout = 10 * time.Second

// refreshLeeway pre-fetches a new token this long before the current
// one's exp, so a connection racing exp doesn't hand the broker a
// just-expired JWT. Shorter than the broker's default clock skew
// tolerance (30s on the Ed25519 path), so the two cannot combine
// into a useless token.
const refreshLeeway = 30 * time.Second

// Source caches an access token and refreshes it on demand when the
// cached token is within refreshLeeway of its expiry.
type Source struct {
	tokenURL     string
	clientID     string
	clientSecret string
	resource     string
	scope        string
	client       *http.Client

	mu           sync.Mutex
	cachedBytes  []byte
	cachedExpiry time.Time
}

// NewSource validates the mandatory fields and returns a Source. The
// returned Source performs no I/O — the first Credential call does.
func NewSource(opts Options) (*Source, error) {
	if opts.TokenURL == "" {
		return nil, errors.New("oidc: TokenURL is required")
	}
	if opts.ClientID == "" {
		return nil, errors.New("oidc: ClientID is required")
	}
	if opts.ClientSecret == "" {
		return nil, errors.New("oidc: ClientSecret is required")
	}
	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: tokenFetchTimeout}
	}
	return &Source{
		tokenURL:     opts.TokenURL,
		clientID:     opts.ClientID,
		clientSecret: opts.ClientSecret,
		resource:     opts.Resource,
		scope:        strings.Join(opts.Scopes, " "),
		client:       client,
	}, nil
}

// Credential returns the current access token, fetching a new one if
// the cache is empty or the cached token is within refreshLeeway of
// its exp. Implements sdk.CredentialSource.
func (s *Source) Credential(ctx context.Context) (sdk.Credential, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.cachedBytes != nil && time.Now().Before(s.cachedExpiry.Add(-refreshLeeway)) {
		return sdk.JWTCredential(s.cachedBytes), nil
	}

	bytes, expiry, err := s.fetch(ctx)
	if err != nil {
		return sdk.Credential{}, err
	}
	s.cachedBytes = bytes
	s.cachedExpiry = expiry
	return sdk.JWTCredential(bytes), nil
}

// tokenResponse is RFC 6749 §5.1 — the JSON shape of a successful
// /oauth/token response. The fields Holocron actually reads are
// AccessToken and ExpiresIn; the rest are decoded so the JSON
// decoder doesn't fail on them but are not consulted.
type tokenResponse struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	ExpiresIn   int    `json:"expires_in"`
	Scope       string `json:"scope,omitempty"`
}

// errorResponse is RFC 6749 §5.2 — the JSON shape of a failed
// /oauth/token response.
type errorResponse struct {
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description"`
}

// fetch posts to the token endpoint and returns (bytes, absolute-exp).
// Caller holds s.mu.
func (s *Source) fetch(ctx context.Context) ([]byte, time.Time, error) {
	form := url.Values{}
	form.Set("grant_type", "client_credentials")
	form.Set("client_id", s.clientID)
	form.Set("client_secret", s.clientSecret)
	if s.resource != "" {
		form.Set("resource", s.resource)
	}
	if s.scope != "" {
		form.Set("scope", s.scope)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("oidc: build token request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("oidc: fetch token from %s: %w", s.tokenURL, err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("oidc: read token response: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		var oauthErr errorResponse
		if jerr := json.Unmarshal(body, &oauthErr); jerr == nil && oauthErr.Error != "" {
			return nil, time.Time{}, fmt.Errorf("oidc: token endpoint returned %s: %s (%s)", resp.Status, oauthErr.Error, oauthErr.ErrorDescription)
		}
		return nil, time.Time{}, fmt.Errorf("oidc: token endpoint returned %s: %s", resp.Status, truncate(body, 256))
	}

	var tok tokenResponse
	if err := json.Unmarshal(body, &tok); err != nil {
		return nil, time.Time{}, fmt.Errorf("oidc: decode token response: %w", err)
	}
	if tok.AccessToken == "" {
		return nil, time.Time{}, errors.New("oidc: token endpoint returned no access_token")
	}
	if tok.ExpiresIn <= 0 {
		return nil, time.Time{}, fmt.Errorf("oidc: token endpoint returned non-positive expires_in=%d", tok.ExpiresIn)
	}

	expiry := time.Now().Add(time.Duration(tok.ExpiresIn) * time.Second)
	return []byte(tok.AccessToken), expiry, nil
}

// truncate limits a byte slice to n bytes for inclusion in an error
// message, so a large garbage response doesn't balloon the error.
func truncate(b []byte, n int) string {
	if len(b) <= n {
		return string(b)
	}
	return string(b[:n]) + "…(truncated)"
}
