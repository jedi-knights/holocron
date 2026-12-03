package tlsconfig

import (
	"crypto/tls"
	"fmt"
	"sync"
)

// Reloader caches a tls.Certificate loaded from disk and re-reads
// the cert/key files on Reload. Hand the GetCertificate method to
// tls.Config.GetCertificate for a listener that picks up new cert
// material without a restart.
//
// Safe for concurrent GetCertificate / Reload. A Reload that fails
// (unreadable file, bad PEM, mismatched key) returns the error and
// leaves the previously loaded cert in place — a failed reload
// must never take a running listener down.
type Reloader struct {
	certFile, keyFile string

	mu   sync.RWMutex
	cert *tls.Certificate
}

// NewReloader reads the cert/key pair from disk and returns a
// Reloader primed with it. Returns an error if the initial load
// fails — callers should treat that as a startup failure.
func NewReloader(certFile, keyFile string) (*Reloader, error) {
	if certFile == "" || keyFile == "" {
		return nil, fmt.Errorf("tlsconfig: NewReloader needs cert and key paths")
	}
	r := &Reloader{certFile: certFile, keyFile: keyFile}
	if err := r.Reload(); err != nil {
		return nil, err
	}
	return r, nil
}

// Reload re-reads the cert/key pair from disk and atomically swaps
// the live cert. On error the previously loaded cert stays active.
func (r *Reloader) Reload() error {
	cert, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		return fmt.Errorf("tlsconfig: reload cert/key: %w", err)
	}
	r.mu.Lock()
	r.cert = &cert
	r.mu.Unlock()
	return nil
}

// GetCertificate is suitable for tls.Config.GetCertificate. Returns
// the currently loaded cert; never nil for a Reloader built via
// NewReloader (which fails its constructor on an unreadable initial
// load).
func (r *Reloader) GetCertificate(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.cert, nil
}
