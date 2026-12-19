package portalauth_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/portalauth"
)

// serveJWKS returns an httptest server that publishes one RSA key
// under the given kid. Tests use this to exercise the full
// JWKS-fetch → KeySource path without an external issuer.
func serveJWKS(t *testing.T, kid string, pub *rsa.PublicKey) *httptest.Server {
	t.Helper()
	nB64 := base64.RawURLEncoding.EncodeToString(pub.N.Bytes())
	eBytes := big.NewInt(int64(pub.E)).Bytes()
	eB64 := base64.RawURLEncoding.EncodeToString(eBytes)
	body, err := json.Marshal(map[string]any{
		"keys": []map[string]string{{
			"kty": "RSA",
			"kid": kid,
			"n":   nB64,
			"e":   eB64,
			"use": "sig",
		}},
	})
	if err != nil {
		t.Fatalf("marshal jwks: %v", err)
	}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
}

func TestNewJWKSKeySource_ResolvesKeyByKid(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	srv := serveJWKS(t, "k1", &priv.PublicKey)
	defer srv.Close()

	ks, err := portalauth.NewJWKSKeySource(srv.URL, time.Hour)
	if err != nil {
		t.Fatalf("NewJWKSKeySource: %v", err)
	}
	got, err := ks(context.Background(), "k1")
	if err != nil {
		t.Fatalf("KeySource: %v", err)
	}
	if got.N.Cmp(priv.N) != 0 || got.E != priv.E {
		t.Error("returned key does not match the published key")
	}
}

func TestNewJWKSKeySource_UnknownKidFailsAfterCooldown(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	srv := serveJWKS(t, "k1", &priv.PublicKey)
	defer srv.Close()

	// Cooldown=0 lets every miss re-fetch — the published key still
	// doesn't carry "k2", so lookup must error twice in a row.
	ks, err := portalauth.NewJWKSKeySource(srv.URL, time.Hour, portalauth.WithJWKSRefreshCooldown(0))
	if err != nil {
		t.Fatalf("NewJWKSKeySource: %v", err)
	}
	if _, err := ks(context.Background(), "k2"); err == nil {
		t.Fatal("expected error for unknown kid")
	}
	if _, err := ks(context.Background(), "k2"); err == nil {
		t.Fatal("expected error on second unknown-kid lookup")
	}
}

func TestNewJWKSKeySource_EmptyURLRejected(t *testing.T) {
	if _, err := portalauth.NewJWKSKeySource("", time.Hour); err == nil {
		t.Fatal("expected error for empty URL")
	}
}

func TestNewJWKSKeySource_UnreachableURLFailsAtConstruction(t *testing.T) {
	// 127.0.0.1:1 is RFC 5735 tcp-mux — reliably refuses on every
	// platform that has lo up.
	_, err := portalauth.NewJWKSKeySource("http://127.0.0.1:1/jwks", time.Hour,
		portalauth.WithJWKSHTTPClient(&http.Client{Timeout: 200 * time.Millisecond}))
	if err == nil {
		t.Fatal("expected initial-fetch error")
	}
}
