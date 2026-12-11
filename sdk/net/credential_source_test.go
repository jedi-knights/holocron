package net_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// recordingSource implements sdk.CredentialSource and counts calls so
// tests can assert the transport actually goes through the source
// every connect rather than caching a value from option-application
// time.
type recordingSource struct {
	cred  sdk.Credential
	calls int32
	err   error
}

func (r *recordingSource) Credential(context.Context) (sdk.Credential, error) {
	atomic.AddInt32(&r.calls, 1)
	if r.err != nil {
		return sdk.Credential{}, r.err
	}
	return r.cred, nil
}

func (r *recordingSource) Calls() int { return int(atomic.LoadInt32(&r.calls)) }

func TestWithCredentialSource_HandshakeCarriesSourceCredential(t *testing.T) {
	// Arrange — a fake broker that captures the handshake, and a
	// source that returns a known JWT credential.
	addr, handshakes := fakeBroker(t)
	src := &recordingSource{cred: sdk.JWTCredential([]byte("eyJhbGciOiJSUzI1NiJ9.payload.sig"))}

	tr, err := holocronnet.Dial(addr, holocronnet.WithCredentialSource(src))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })

	// Act — force the lazy connect.
	forceDial(t, tr)

	// Assert
	hs := <-handshakes
	if hs.CredentialKind != sdk.CredentialJWT {
		t.Errorf("CredentialKind = %d, want %d", hs.CredentialKind, sdk.CredentialJWT)
	}
	if string(hs.Credential) != "eyJhbGciOiJSUzI1NiJ9.payload.sig" {
		t.Errorf("Credential = %q, want handshake to carry the token from the source", hs.Credential)
	}
	if src.Calls() < 1 {
		t.Errorf("source.Credential never invoked; the transport is not routing through CredentialSource")
	}
}

func TestWithCredentialSource_FetchErrorFailsDialWithoutTCPConnect(t *testing.T) {
	// Arrange — the source refuses to produce a credential. The
	// transport must surface this as an error from the RPC path
	// without establishing a TCP connection against the broker
	// (otherwise an operator sees a half-open socket + confusing
	// handshake rejection instead of the real root cause).
	src := &recordingSource{err: errors.New("fake OIDC outage")}

	tr, err := holocronnet.Dial("127.0.0.1:1", holocronnet.WithCredentialSource(src))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })

	// Act
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err = tr.HighWater(ctx, proto.PartitionRef{Topic: "probe", Index: 0})

	// Assert
	if err == nil {
		t.Fatal("expected error when credential fetch fails, got nil")
	}
	if !strings.Contains(err.Error(), "fetch credential") {
		t.Errorf("error %q does not identify the fetch-credential step", err)
	}
	if !strings.Contains(err.Error(), "fake OIDC outage") {
		t.Errorf("error %q does not wrap the source's underlying error", err)
	}
	if src.Calls() != 1 {
		t.Errorf("source called %d times, want exactly 1", src.Calls())
	}
}

func TestWithCredential_WrapsAsStaticSource(t *testing.T) {
	// Arrange — the sugared WithCredential must put the credential on
	// every new connection's handshake exactly like WithCredentialSource
	// would with a StaticCredentialSource.
	addr, handshakes := fakeBroker(t)
	want := sdk.JWTCredential([]byte("static.jwt.sig"))

	tr, err := holocronnet.Dial(addr, holocronnet.WithCredential(want))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })

	// Act
	forceDial(t, tr)

	// Assert
	hs := <-handshakes
	if hs.CredentialKind != sdk.CredentialJWT {
		t.Errorf("CredentialKind = %d, want JWT", hs.CredentialKind)
	}
	if string(hs.Credential) != "static.jwt.sig" {
		t.Errorf("Credential = %q, want handshake to carry the static bytes", hs.Credential)
	}
}
