package oidc_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/sdk"
	"github.com/jedi-knights/holocron/sdk/oidc"
)

// fakeTokenEndpoint runs an in-process /oauth/token that captures
// each request's form parameters and replies with a configurable
// token. The nextExpiresIn knob lets a test force a short-lived
// token and then watch the Source refresh when the clock advances.
type fakeTokenEndpoint struct {
	server    *httptest.Server
	received  chan url.Values
	calls     int32
	expiresIn int
	token     string
	status    int
}

func newFakeTokenEndpoint(t *testing.T) *fakeTokenEndpoint {
	t.Helper()
	f := &fakeTokenEndpoint{
		received:  make(chan url.Values, 8),
		expiresIn: 3600,
		token:     "eyJhbGciOiJSUzI1NiJ9.first.sig",
		status:    http.StatusOK,
	}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&f.calls, 1)
		_ = r.ParseForm()
		f.received <- r.PostForm
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(f.status)
		if f.status == http.StatusOK {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": f.token,
				"token_type":   "Bearer",
				"expires_in":   f.expiresIn,
				"scope":        "produce:events",
			})
		} else {
			_ = json.NewEncoder(w).Encode(map[string]string{
				"error":             "invalid_client",
				"error_description": "bad secret",
			})
		}
	}))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeTokenEndpoint) URL() string { return f.server.URL + "/oauth/token" }

func (f *fakeTokenEndpoint) Calls() int { return int(atomic.LoadInt32(&f.calls)) }

func TestNewSource_RequiresMandatoryFields(t *testing.T) {
	// Arrange / Act / Assert
	tests := []struct {
		name string
		opts oidc.Options
		want string
	}{
		{"missing TokenURL", oidc.Options{ClientID: "c", ClientSecret: "s"}, "TokenURL"},
		{"missing ClientID", oidc.Options{TokenURL: "https://x/oauth/token", ClientSecret: "s"}, "ClientID"},
		{"missing ClientSecret", oidc.Options{TokenURL: "https://x/oauth/token", ClientID: "c"}, "ClientSecret"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := oidc.NewSource(tt.opts)
			if err == nil {
				t.Fatalf("expected error for %s", tt.name)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not name the missing field %q", err, tt.want)
			}
		})
	}
}

func TestSource_Credential_SendsExpectedFormParameters(t *testing.T) {
	// Arrange
	f := newFakeTokenEndpoint(t)
	src, err := oidc.NewSource(oidc.Options{
		TokenURL:     f.URL(),
		ClientID:     "holocron-broker-client",
		ClientSecret: "s3cret",
		Resource:     "https://jk-holocron.internal",
		Scopes:       []string{"produce:events", "consume:orders"},
	})
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}

	// Act
	cred, err := src.Credential(context.Background())

	// Assert
	if err != nil {
		t.Fatalf("Credential: %v", err)
	}
	if cred.Kind != sdk.CredentialJWT {
		t.Errorf("cred.Kind = %d, want JWT", cred.Kind)
	}
	if string(cred.Bytes) != "eyJhbGciOiJSUzI1NiJ9.first.sig" {
		t.Errorf("cred.Bytes = %q, want the token the endpoint returned", cred.Bytes)
	}
	form := <-f.received
	if got := form.Get("grant_type"); got != "client_credentials" {
		t.Errorf("grant_type = %q, want client_credentials", got)
	}
	if got := form.Get("client_id"); got != "holocron-broker-client" {
		t.Errorf("client_id = %q", got)
	}
	if got := form.Get("client_secret"); got != "s3cret" {
		t.Errorf("client_secret missing or wrong")
	}
	if got := form.Get("resource"); got != "https://jk-holocron.internal" {
		t.Errorf("resource = %q, want %q", got, "https://jk-holocron.internal")
	}
	if got := form.Get("scope"); got != "produce:events consume:orders" {
		t.Errorf("scope = %q, want space-joined list", got)
	}
}

func TestSource_Credential_OmitsResourceWhenUnset(t *testing.T) {
	// Arrange — if the caller doesn't supply a Resource, don't send
	// a `resource=` form parameter at all (RFC 8707 §2 compliance:
	// the parameter is optional; empty value would fail validation).
	f := newFakeTokenEndpoint(t)
	src, err := oidc.NewSource(oidc.Options{
		TokenURL:     f.URL(),
		ClientID:     "c",
		ClientSecret: "s",
	})
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}

	// Act
	if _, err := src.Credential(context.Background()); err != nil {
		t.Fatalf("Credential: %v", err)
	}

	// Assert
	form := <-f.received
	if _, present := form["resource"]; present {
		t.Errorf("resource form key present when Resource option was empty: %v", form["resource"])
	}
	if _, present := form["scope"]; present {
		t.Errorf("scope form key present when Scopes option was empty: %v", form["scope"])
	}
}

func TestSource_Credential_CachesTokenAcrossCalls(t *testing.T) {
	// Arrange — a healthy endpoint; token lives 1 hour by default.
	f := newFakeTokenEndpoint(t)
	src, err := oidc.NewSource(oidc.Options{
		TokenURL: f.URL(), ClientID: "c", ClientSecret: "s",
	})
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}

	// Act — call Credential 5 times in quick succession.
	for i := 0; i < 5; i++ {
		if _, err := src.Credential(context.Background()); err != nil {
			t.Fatalf("Credential call %d: %v", i, err)
		}
	}

	// Assert — the server was hit exactly once; subsequent calls
	// returned the cached value. Only one form message is sent on
	// f.received (the first call's).
	if got := f.Calls(); got != 1 {
		t.Errorf("fake endpoint called %d times, want 1 (second-through-fifth calls should hit the cache)", got)
	}
}

func TestSource_Credential_RefreshesWhenCachedTokenNearsExpiry(t *testing.T) {
	// Arrange — a token that expires in 1 second. The 30s
	// refreshLeeway constant means the cache is "stale" immediately,
	// so the second Credential call must re-fetch.
	f := newFakeTokenEndpoint(t)
	f.expiresIn = 1

	src, err := oidc.NewSource(oidc.Options{
		TokenURL: f.URL(), ClientID: "c", ClientSecret: "s",
	})
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}

	// Act
	for i := 0; i < 3; i++ {
		if _, err := src.Credential(context.Background()); err != nil {
			t.Fatalf("Credential call %d: %v", i, err)
		}
		<-f.received
	}

	// Assert — each call refetches because the cache is always stale.
	if got := f.Calls(); got != 3 {
		t.Errorf("fake endpoint called %d times, want 3 (near-expiry tokens must not be cached)", got)
	}
}

func TestSource_Credential_PropagatesOAuthErrorResponse(t *testing.T) {
	// Arrange — the endpoint rejects the client.
	f := newFakeTokenEndpoint(t)
	f.status = http.StatusUnauthorized

	src, err := oidc.NewSource(oidc.Options{
		TokenURL: f.URL(), ClientID: "c", ClientSecret: "bad",
	})
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}

	// Act
	_, err = src.Credential(context.Background())

	// Assert
	if err == nil {
		t.Fatal("expected error from 401 response")
	}
	if !strings.Contains(err.Error(), "invalid_client") {
		t.Errorf("error %q does not surface the RFC 6749 error code", err)
	}
	<-f.received
}

func TestSource_Credential_PropagatesTransportError(t *testing.T) {
	// Arrange — a URL that cannot be reached.
	src, err := oidc.NewSource(oidc.Options{
		TokenURL:     "http://127.0.0.1:1/oauth/token",
		ClientID:     "c",
		ClientSecret: "s",
		HTTPClient:   &http.Client{Timeout: 200 * time.Millisecond},
	})
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}

	// Act
	_, err = src.Credential(context.Background())

	// Assert
	if err == nil {
		t.Fatal("expected error when token endpoint unreachable")
	}
	if !strings.Contains(err.Error(), "fetch token") {
		t.Errorf("error %q does not identify the fetch-token step", err)
	}
}

func TestSource_Credential_RejectsMissingAccessToken(t *testing.T) {
	// Arrange — endpoint returns 200 with an empty body.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, `{"token_type":"Bearer","expires_in":60}`)
	}))
	t.Cleanup(server.Close)

	src, err := oidc.NewSource(oidc.Options{
		TokenURL: server.URL, ClientID: "c", ClientSecret: "s",
	})
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}

	// Act
	_, err = src.Credential(context.Background())

	// Assert
	if err == nil {
		t.Fatal("expected error for response missing access_token")
	}
	if !strings.Contains(err.Error(), "access_token") {
		t.Errorf("error %q should name the missing field", err)
	}
}

// Compile-time check that *Source satisfies sdk.CredentialSource —
// catches drift before it surfaces as a runtime assertion panic
// inside transport.
var _ sdk.CredentialSource = (*oidc.Source)(nil)
