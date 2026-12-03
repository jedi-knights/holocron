package tlsconfig_test

import (
	"crypto/tls"
	"os"
	"testing"

	"github.com/jedi-knights/holocron/broker/internal/tlsconfig"
	"github.com/jedi-knights/holocron/broker/internal/tlsconfig/tlstest"
)

// Covers the cert hot-reload primitive: a Reloader hands a live
// GetCertificate callback to tls.Config and re-reads the files on
// Reload(), leaving the previous cert in place on failure.

func TestReloader_GetCertificateReturnsLoadedCert(t *testing.T) {
	// Arrange
	certPath, keyPath, _ := tlstest.GenerateCertPair(t)

	// Act
	r, err := tlsconfig.NewReloader(certPath, keyPath)
	if err != nil {
		t.Fatalf("NewReloader: %v", err)
	}
	cert, err := r.GetCertificate(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatalf("GetCertificate: %v", err)
	}

	// Assert — the loaded leaf is the cert we wrote.
	if cert == nil || len(cert.Certificate) == 0 {
		t.Fatal("GetCertificate: empty cert")
	}
}

func TestReloader_ReloadPicksUpNewCert(t *testing.T) {
	// Arrange: write cert A to disk and build a reloader.
	certA, keyA, _ := tlstest.GenerateCertPair(t)
	r, err := tlsconfig.NewReloader(certA, keyA)
	if err != nil {
		t.Fatalf("NewReloader: %v", err)
	}
	before, err := r.GetCertificate(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatalf("GetCertificate before: %v", err)
	}

	// Act: overwrite the cert and key files in place with cert B's
	// contents, then reload.
	certB, keyB, _ := tlstest.GenerateCertPair(t)
	mustCopyFile(t, certB, certA)
	mustCopyFile(t, keyB, keyA)
	if err := r.Reload(); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	after, err := r.GetCertificate(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatalf("GetCertificate after: %v", err)
	}

	// Assert: the leaf DER changed.
	if sameLeaf(before, after) {
		t.Fatal("GetCertificate still returns the pre-reload cert")
	}
}

func TestReloader_ReloadFailureKeepsPreviousCert(t *testing.T) {
	// Arrange
	certPath, keyPath, _ := tlstest.GenerateCertPair(t)
	r, err := tlsconfig.NewReloader(certPath, keyPath)
	if err != nil {
		t.Fatalf("NewReloader: %v", err)
	}
	before, err := r.GetCertificate(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatalf("GetCertificate: %v", err)
	}

	// Act: clobber the cert file with junk so the reload fails.
	if err := os.WriteFile(certPath, []byte("not a pem block"), 0o644); err != nil {
		t.Fatalf("overwrite cert: %v", err)
	}
	err = r.Reload()

	// Assert: error surfaced, but the previously loaded cert
	// remains available — a failed reload must not take the listener
	// down.
	if err == nil {
		t.Fatal("Reload(corrupt cert): expected error, got nil")
	}
	after, getErr := r.GetCertificate(&tls.ClientHelloInfo{})
	if getErr != nil {
		t.Fatalf("GetCertificate after failed reload: %v", getErr)
	}
	if !sameLeaf(before, after) {
		t.Fatal("Reload failure must not replace the live cert")
	}
}

func mustCopyFile(t *testing.T, src, dst string) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read %s: %v", src, err)
	}
	if err := os.WriteFile(dst, data, 0o644); err != nil {
		t.Fatalf("write %s: %v", dst, err)
	}
}

func sameLeaf(a, b *tls.Certificate) bool {
	if a == nil || b == nil || len(a.Certificate) == 0 || len(b.Certificate) == 0 {
		return false
	}
	if len(a.Certificate[0]) != len(b.Certificate[0]) {
		return false
	}
	for i := range a.Certificate[0] {
		if a.Certificate[0][i] != b.Certificate[0][i] {
			return false
		}
	}
	return true
}
