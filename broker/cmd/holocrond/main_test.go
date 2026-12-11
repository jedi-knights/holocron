package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/broker/internal/tlsconfig/tlstest"
)

// TLS flag validation must fail fast — before the broker is opened or the
// signal-handling loop begins — so that misconfiguration surfaces as an
// immediate error from run() rather than a hung process.

func TestRun_TLSCertWithoutKey(t *testing.T) {
	cert := filepath.Join(t.TempDir(), "cert.pem")
	err := run([]string{"--memory", "--listen=", "--tls-cert", cert})
	if err == nil {
		t.Fatal("expected error when --tls-key missing, got nil")
	}
	if !strings.Contains(err.Error(), "tls") && !strings.Contains(err.Error(), "TLS") {
		t.Errorf("expected TLS-related error, got %q", err)
	}
}

func TestRun_TLSKeyWithoutCert(t *testing.T) {
	key := filepath.Join(t.TempDir(), "key.pem")
	err := run([]string{"--memory", "--listen=", "--tls-key", key})
	if err == nil {
		t.Fatal("expected error when --tls-cert missing, got nil")
	}
}

func TestRun_TLSRequireClientCertWithoutCA(t *testing.T) {
	cert, key, _ := tlstest.GenerateCertPair(t)
	err := run([]string{
		"--memory", "--listen=",
		"--tls-cert", cert, "--tls-key", key,
		"--tls-require-client-cert",
	})
	if err == nil {
		t.Fatal("expected error when --tls-require-client-cert without --tls-client-ca, got nil")
	}
}

func TestRun_TLSBadCertPath(t *testing.T) {
	bogus := filepath.Join(t.TempDir(), "nope.pem")
	err := run([]string{
		"--memory", "--listen=",
		"--tls-cert", bogus, "--tls-key", bogus,
	})
	if err == nil {
		t.Fatal("expected error for nonexistent cert/key files, got nil")
	}
}

func TestRun_TLSMinVersionInvalid(t *testing.T) {
	cert, key, _ := tlstest.GenerateCertPair(t)
	err := run([]string{
		"--memory", "--listen=",
		"--tls-cert", cert, "--tls-key", key,
		"--tls-min-version", "1.1",
	})
	if err == nil {
		t.Fatal("expected error for invalid --tls-min-version, got nil")
	}
}

func TestRun_TLSFlagsRequireListener(t *testing.T) {
	cert, key, _ := tlstest.GenerateCertPair(t)
	err := run([]string{
		"--memory", "--listen=",
		"--tls-cert", cert, "--tls-key", key,
	})
	if err == nil {
		t.Fatal("expected error when TLS flags supplied with empty --listen, got nil")
	}
	if !strings.Contains(err.Error(), "listen") {
		t.Errorf("expected error to mention --listen, got %q", err)
	}
}

// Cluster TLS is symmetric mTLS: every node is both a server (accepting
// peer connections) and a client (dialing peers), so all three of cert,
// key, and CA are mandatory together. Half-encrypted Raft is not a
// supported state.

func TestRun_ClusterTLSCertOnly(t *testing.T) {
	cert := filepath.Join(t.TempDir(), "cert.pem")
	err := run([]string{
		"--memory", "--listen=",
		"--cluster", "--node-id=n1",
		"--cluster-tls-cert", cert,
	})
	if err == nil {
		t.Fatal("expected error when --cluster-tls-cert supplied alone, got nil")
	}
}

func TestRun_ClusterTLSCertKeyWithoutCA(t *testing.T) {
	cert, key, _ := tlstest.GenerateCertPair(t)
	err := run([]string{
		"--memory", "--listen=",
		"--cluster", "--node-id=n1",
		"--cluster-tls-cert", cert, "--cluster-tls-key", key,
	})
	if err == nil {
		t.Fatal("expected error when --cluster-tls-ca missing, got nil")
	}
	if !strings.Contains(err.Error(), "cluster-tls-ca") {
		t.Errorf("expected error to mention --cluster-tls-ca, got %q", err)
	}
}

func TestRun_ClusterTLSCAWithoutCertKey(t *testing.T) {
	_, _, ca := tlstest.GenerateCertPair(t)
	err := run([]string{
		"--memory", "--listen=",
		"--cluster", "--node-id=n1",
		"--cluster-tls-ca", ca,
	})
	if err == nil {
		t.Fatal("expected error when --cluster-tls-ca supplied without cert+key, got nil")
	}
}

func TestRun_ClusterTLSBadCertPath(t *testing.T) {
	bogus := filepath.Join(t.TempDir(), "nope.pem")
	_, _, ca := tlstest.GenerateCertPair(t)
	err := run([]string{
		"--memory", "--listen=",
		"--cluster", "--node-id=n1",
		"--cluster-tls-cert", bogus,
		"--cluster-tls-key", bogus,
		"--cluster-tls-ca", ca,
	})
	if err == nil {
		t.Fatal("expected error for nonexistent cluster cert/key, got nil")
	}
}

func TestRun_ClusterTLSWithoutClusterMode(t *testing.T) {
	cert, key, ca := tlstest.GenerateCertPair(t)
	err := run([]string{
		"--memory", "--listen=",
		"--cluster-tls-cert", cert,
		"--cluster-tls-key", key,
		"--cluster-tls-ca", ca,
	})
	if err == nil {
		t.Fatal("expected error when cluster TLS supplied without --cluster, got nil")
	}
	if !strings.Contains(err.Error(), "--cluster") {
		t.Errorf("expected error to mention --cluster, got %q", err)
	}
}

// Auth flag validation must fail fast — before the broker is opened
// or the signal-handling loop begins — so bad config surfaces as an
// immediate error from run() rather than a hung process.

func TestRun_AuthIssuerKeyBadPath(t *testing.T) {
	bogus := filepath.Join(t.TempDir(), "missing.pem")
	err := run([]string{
		"--memory", "--listen=",
		"--auth-issuer-key", bogus,
	})
	if err == nil {
		t.Fatal("expected error for nonexistent --auth-issuer-key path, got nil")
	}
}

func TestRun_AuthIssuerKeyBadPEM(t *testing.T) {
	junk := filepath.Join(t.TempDir(), "junk.pem")
	if err := os.WriteFile(junk, []byte("not pem material\n"), 0o600); err != nil {
		t.Fatalf("write junk: %v", err)
	}
	err := run([]string{
		"--memory", "--listen=",
		"--auth-issuer-key", junk,
	})
	if err == nil {
		t.Fatal("expected error for non-PEM --auth-issuer-key file, got nil")
	}
}

func TestRun_AuthIssuerKeyRequiresListener(t *testing.T) {
	keyPath := writeEd25519PublicKeyPEM(t)
	err := run([]string{
		"--memory", "--listen=",
		"--auth-issuer-key", keyPath,
	})
	if err == nil {
		t.Fatal("expected error when --auth-issuer-key supplied without --listen, got nil")
	}
	if !strings.Contains(err.Error(), "listen") {
		t.Errorf("expected error to mention --listen, got %q", err)
	}
}

func TestRun_AuthDenylistWithoutIssuer(t *testing.T) {
	denylistPath := filepath.Join(t.TempDir(), "deny.txt")
	if err := os.WriteFile(denylistPath, []byte("alice\n"), 0o600); err != nil {
		t.Fatalf("write denylist: %v", err)
	}
	err := run([]string{
		"--memory", "--listen=",
		"--auth-denylist", denylistPath,
	})
	if err == nil {
		t.Fatal("expected error when --auth-denylist supplied without --auth-issuer-key, got nil")
	}
	if !strings.Contains(err.Error(), "issuer") {
		t.Errorf("expected error to mention --auth-issuer-key, got %q", err)
	}
}

func TestRun_AuthDenylistBadPath(t *testing.T) {
	keyPath := writeEd25519PublicKeyPEM(t)
	bogus := filepath.Join(t.TempDir(), "missing-deny.txt")
	err := run([]string{
		"--memory", "--listen=:0",
		"--auth-issuer-key", keyPath,
		"--auth-denylist", bogus,
	})
	if err == nil {
		t.Fatal("expected error for nonexistent --auth-denylist file, got nil")
	}
}

// --metrics-listen wires b.ListenMetrics so standalone daemons expose
// Prometheus /metrics. A syntactically malformed address must fail
// through the wrap prefix "metrics listen" so operators can tell at a
// glance that the metrics listener is what rejected the config.
//
// Arrange: a bind address with an invalid port literal.
// Act:     run() with that value and no wire listener.
// Assert:  non-nil error wrapped with "metrics listen".

func TestRun_MetricsListenBadAddr(t *testing.T) {
	// Arrange
	badAddr := ":not-a-port"

	// Act
	err := run([]string{"--memory", "--listen=", "--metrics-listen", badAddr})

	// Assert
	if err == nil {
		t.Fatal("expected error for malformed --metrics-listen, got nil")
	}
	if !strings.Contains(err.Error(), "metrics listen") {
		t.Errorf("expected error to be wrapped with \"metrics listen:\", got %q", err)
	}
}

// writeEd25519PublicKeyPEM generates an Ed25519 keypair, encodes the
// public key as a PKIX PEM block, writes it to t.TempDir(), and
// returns the path. Used to validate --auth-issuer-key flag parsing
// without requiring openssl on the test runner.
func writeEd25519PublicKeyPEM(t *testing.T) string {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519.GenerateKey: %v", err)
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatalf("MarshalPKIXPublicKey: %v", err)
	}
	path := filepath.Join(t.TempDir(), "issuer.pub.pem")
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	if err := pem.Encode(f, &pem.Block{Type: "PUBLIC KEY", Bytes: der}); err != nil {
		_ = f.Close()
		t.Fatalf("encode pem: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
	return path
}

// --- inspection API (--admin-listen) ---
//
// The inspection API returns message payloads, so its flag validation
// is stricter than the other listeners': binding it without deciding
// about authentication is a startup error, not a warning. Every check
// below must fail before the broker is opened or the signal loop
// begins, so misconfiguration surfaces as an immediate error from
// run() rather than a process that silently serves records to anyone.

func TestRun_AdminListenRequiresAnAuthDecision(t *testing.T) {
	// Arrange: an admin listener with neither auth nor an explicit
	// opt-out. Fail closed — this is the whole point of the guard.

	// Act
	err := run([]string{"--memory", "--listen=", "--admin-listen", "127.0.0.1:0"})

	// Assert
	if err == nil {
		t.Fatal("expected error for --admin-listen without an auth decision, got nil")
	}
	// The message must name both ways out, or the operator has to read
	// the source to find them.
	for _, want := range []string{"--auth-issuer-key", "--admin-allow-anonymous"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}

func TestRun_AdminListenAcceptsExplicitAnonymous(t *testing.T) {
	// The opt-out must actually work — a guard with no escape hatch
	// just blocks the loopback-dashboard deployment shape. Bad address
	// so run() returns instead of blocking on the signal loop.

	// Act
	err := run([]string{
		"--memory", "--listen=",
		"--admin-listen", ":not-a-port",
		"--admin-allow-anonymous",
	})

	// Assert: it got past the auth guard and failed on the address.
	if err == nil {
		t.Fatal("expected a bind error, got nil")
	}
	if strings.Contains(err.Error(), "--admin-allow-anonymous") {
		t.Errorf("auth guard still fired despite the explicit opt-out: %q", err)
	}
	if !strings.Contains(err.Error(), "admin listen") {
		t.Errorf("expected error wrapped with \"admin listen:\", got %q", err)
	}
}

func TestRun_AdminListenSatisfiedByAuthIssuerKey(t *testing.T) {
	// Configuring wire auth is the other way to satisfy the guard: the
	// same verifier gates the inspection API, so there is no second
	// key flag to forget.
	// Arrange
	keyPath := writeEd25519PublicKeyPEM(t)

	// Act
	err := run([]string{
		"--memory", "--listen", "127.0.0.1:0",
		"--auth-issuer-key", keyPath,
		"--admin-listen", ":not-a-port",
	})

	// Assert
	if err == nil {
		t.Fatal("expected a bind error, got nil")
	}
	if !strings.Contains(err.Error(), "admin listen") {
		t.Errorf("expected error wrapped with \"admin listen:\", got %q", err)
	}
}

func TestRun_AdminFlagsRequireAdminListen(t *testing.T) {
	// Every admin-scoped flag is inert without the listener. Accepting
	// one silently is how an operator ends up believing TLS is on when
	// nothing is listening at all.
	cert, key, _ := tlstest.GenerateCertPair(t)

	tests := []struct {
		name string
		args []string
	}{
		{name: "tls cert and key", args: []string{"--admin-tls-cert", cert, "--admin-tls-key", key}},
		{name: "cors origin", args: []string{"--admin-cors-origin", "https://ops.example.com"}},
		{name: "allow anonymous", args: []string{"--admin-allow-anonymous"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Act
			err := run(append([]string{"--memory", "--listen=", "--admin-listen="}, tt.args...))

			// Assert
			if err == nil {
				t.Fatalf("expected error for %v without --admin-listen, got nil", tt.args)
			}
			if !strings.Contains(err.Error(), "--admin-listen") {
				t.Errorf("expected error to mention --admin-listen, got %q", err)
			}
		})
	}
}

func TestRun_AdminTLSCertWithoutKey(t *testing.T) {
	// Arrange
	cert, _, _ := tlstest.GenerateCertPair(t)

	// Act
	err := run([]string{
		"--memory", "--listen=",
		"--admin-listen", "127.0.0.1:0", "--admin-allow-anonymous",
		"--admin-tls-cert", cert,
	})

	// Assert
	if err == nil {
		t.Fatal("expected error for --admin-tls-cert without --admin-tls-key, got nil")
	}
}

func TestRun_AdminCORSWildcardRejected(t *testing.T) {
	// A wildcard origin on a payload-reading API lets any page on the
	// internet read messages through a visiting operator's browser.
	// Rejected at startup rather than at the first request.

	// Act
	err := run([]string{
		"--memory", "--listen=",
		"--admin-listen", "127.0.0.1:0", "--admin-allow-anonymous",
		"--admin-cors-origin", "*",
	})

	// Assert
	if err == nil {
		t.Fatal("expected error for wildcard --admin-cors-origin, got nil")
	}
	if !strings.Contains(err.Error(), "*") {
		t.Errorf("expected error to name the rejected wildcard, got %q", err)
	}
}

func TestRun_AdminListenBadAddr(t *testing.T) {
	// Act
	err := run([]string{
		"--memory", "--listen=",
		"--admin-listen", ":not-a-port", "--admin-allow-anonymous",
	})

	// Assert
	if err == nil {
		t.Fatal("expected error for malformed --admin-listen, got nil")
	}
	if !strings.Contains(err.Error(), "admin listen") {
		t.Errorf("expected error wrapped with \"admin listen:\", got %q", err)
	}
}

// --- JWKS (external OIDC issuer) flag validation ---
//
// The JWKS auth scheme accepts RS256 JWTs signed by a key published
// at a remote JWKS endpoint. Flag validation must fail fast — like
// every other auth-mode gate — so the daemon never starts with an
// incoherent JWKS configuration.

func TestRun_AuthJWKSMutuallyExclusiveWithIssuerKey(t *testing.T) {
	// Arrange
	keyPath := writeEd25519PublicKeyPEM(t)

	// Act
	err := run([]string{
		"--memory", "--listen=:0",
		"--auth-issuer-key", keyPath,
		"--auth-jwks-url", "https://example.invalid/jwks",
		"--auth-expected-issuer", "https://example.invalid",
		"--auth-expected-audience", "holocron-broker",
	})

	// Assert
	if err == nil {
		t.Fatal("expected error when --auth-issuer-key and --auth-jwks-url are both set, got nil")
	}
	if !strings.Contains(err.Error(), "mutually exclusive") {
		t.Errorf("expected mutually-exclusive error, got %q", err)
	}
}

func TestRun_AuthJWKSRequiresExpectedIssuer(t *testing.T) {
	// Act
	err := run([]string{
		"--memory", "--listen=:0",
		"--auth-jwks-url", "https://example.invalid/jwks",
		"--auth-expected-audience", "holocron-broker",
	})

	// Assert
	if err == nil {
		t.Fatal("expected error when --auth-jwks-url is set without --auth-expected-issuer, got nil")
	}
	if !strings.Contains(err.Error(), "--auth-expected-issuer") {
		t.Errorf("expected error to mention --auth-expected-issuer, got %q", err)
	}
}

func TestRun_AuthJWKSRequiresExpectedAudience(t *testing.T) {
	// Act
	err := run([]string{
		"--memory", "--listen=:0",
		"--auth-jwks-url", "https://example.invalid/jwks",
		"--auth-expected-issuer", "https://example.invalid",
	})

	// Assert
	if err == nil {
		t.Fatal("expected error when --auth-jwks-url is set without --auth-expected-audience, got nil")
	}
	if !strings.Contains(err.Error(), "--auth-expected-audience") {
		t.Errorf("expected error to mention --auth-expected-audience, got %q", err)
	}
}

func TestRun_AuthExpectedIssuerOrphan(t *testing.T) {
	// Act — issuer set without the URL that would make it meaningful.
	err := run([]string{
		"--memory", "--listen=:0",
		"--auth-expected-issuer", "https://example.invalid",
	})

	// Assert
	if err == nil {
		t.Fatal("expected error when --auth-expected-issuer is set without --auth-jwks-url, got nil")
	}
	if !strings.Contains(err.Error(), "--auth-jwks-url") {
		t.Errorf("expected error to mention --auth-jwks-url, got %q", err)
	}
}

func TestRun_AuthAccountClaimOrphan(t *testing.T) {
	// Act — account-claim set without the URL that would make it
	// meaningful (Ed25519 tokens carry holocron.account natively).
	err := run([]string{
		"--memory", "--listen=:0",
		"--auth-account-claim", "tenant",
	})

	// Assert
	if err == nil {
		t.Fatal("expected error when --auth-account-claim is set without --auth-jwks-url, got nil")
	}
	if !strings.Contains(err.Error(), "--auth-jwks-url") {
		t.Errorf("expected error to mention --auth-jwks-url, got %q", err)
	}
}

func TestRun_AuthExpectedAudienceOrphan(t *testing.T) {
	// Act
	err := run([]string{
		"--memory", "--listen=:0",
		"--auth-expected-audience", "holocron-broker",
	})

	// Assert
	if err == nil {
		t.Fatal("expected error when --auth-expected-audience is set without --auth-jwks-url, got nil")
	}
	if !strings.Contains(err.Error(), "--auth-jwks-url") {
		t.Errorf("expected error to mention --auth-jwks-url, got %q", err)
	}
}

func TestRun_AuthJWKSRequiresListener(t *testing.T) {
	// Arrange — a reachable JWKS so construction would otherwise succeed.
	url := startJWKSTestServer(t)

	// Act
	err := run([]string{
		"--memory", "--listen=",
		"--auth-jwks-url", url,
		"--auth-expected-issuer", "https://example.invalid",
		"--auth-expected-audience", "holocron-broker",
	})

	// Assert
	if err == nil {
		t.Fatal("expected error when JWKS auth supplied without --listen, got nil")
	}
	if !strings.Contains(err.Error(), "listen") {
		t.Errorf("expected error to mention --listen, got %q", err)
	}
}

func TestRun_AuthJWKSUnreachable(t *testing.T) {
	// Arrange — a port nothing is listening on.
	const unreachable = "http://127.0.0.1:1/jwks"

	// Act
	err := run([]string{
		"--memory", "--listen=:0",
		"--auth-jwks-url", unreachable,
		"--auth-expected-issuer", "https://example.invalid",
		"--auth-expected-audience", "holocron-broker",
	})

	// Assert
	if err == nil {
		t.Fatal("expected error when JWKS endpoint unreachable, got nil")
	}
	if !strings.Contains(err.Error(), "--auth-jwks-url") {
		t.Errorf("expected error wrapped with --auth-jwks-url, got %q", err)
	}
}

func TestLoadAuthVerifier_JWKSWithDenylist(t *testing.T) {
	// Arrange — the denylist composes with the JWKS verifier: the
	// returned *auth.JWKSVerifier consults the returned MemoryDenyList
	// on every Verify so SIGHUP reload can flip entries without a
	// rebuild. Asserted here through loadAuthVerifier directly rather
	// than through run() so we can observe both returned values.
	url := startJWKSTestServer(t)
	denylistPath := filepath.Join(t.TempDir(), "deny.txt")
	if err := os.WriteFile(denylistPath, []byte("alice\n"), 0o600); err != nil {
		t.Fatalf("write denylist: %v", err)
	}

	// Act
	v, deny, err := loadAuthVerifier("", url, "https://example.invalid", "holocron-broker", "", denylistPath)

	// Assert
	if err != nil {
		t.Fatalf("loadAuthVerifier: %v", err)
	}
	if _, ok := v.(*auth.JWKSVerifier); !ok {
		t.Errorf("expected *auth.JWKSVerifier, got %T", v)
	}
	if deny == nil {
		t.Fatal("expected a MemoryDenyList alongside the JWKS verifier for SIGHUP reload, got nil")
	}
	if !deny.Contains("alice") {
		t.Errorf("denylist did not load %q from the file", "alice")
	}
}

// TestLoadAuthVerifier_JWKSHappyPath exercises loadAuthVerifier
// directly so we can observe the returned verifier without having to
// start the broker and send traffic to it.
func TestLoadAuthVerifier_JWKSHappyPath(t *testing.T) {
	// Arrange
	url := startJWKSTestServer(t)

	// Act
	v, denylist, err := loadAuthVerifier("", url, "https://example.invalid", "holocron-broker", "", "")

	// Assert
	if err != nil {
		t.Fatalf("loadAuthVerifier: %v", err)
	}
	if _, ok := v.(*auth.JWKSVerifier); !ok {
		t.Errorf("expected *auth.JWKSVerifier, got %T", v)
	}
	if denylist != nil {
		t.Errorf("expected nil denylist for JWKS path, got %v", denylist)
	}
	if got := authSchemeDescription(v); got != "jwt-rs256-jwks" {
		t.Errorf("authSchemeDescription = %q, want %q", got, "jwt-rs256-jwks")
	}
}

// startJWKSTestServer runs an in-process httptest server that serves
// a valid JWKS containing one RSA key. It exists so daemon-level
// flag tests can point --auth-jwks-url at a reachable endpoint
// without tokens — the tests validate flag wiring, not verification.
func startJWKSTestServer(t *testing.T) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	doc := map[string]any{
		"keys": []map[string]any{
			{
				"kty": "RSA",
				"kid": "k1",
				"use": "sig",
				"alg": "RS256",
				"n":   base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
				"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
			},
		},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/jwks.json", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(doc); err != nil {
			t.Errorf("encode jwks: %v", err)
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL + "/.well-known/jwks.json"
}
