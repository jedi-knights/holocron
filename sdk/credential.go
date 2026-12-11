package sdk

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/jedi-knights/holocron/proto"
)

// CredentialSource produces a Credential on demand, possibly fetching
// or refreshing it from an upstream issuer. The Transport invokes
// Credential at every new connection's handshake, so a short-lived
// token (e.g. an OIDC access token with a 5-minute exp) can be
// refreshed transparently as connections cycle.
//
// Implementations must be safe for concurrent use — Transport dial
// paths can be entered from multiple goroutines at once.
//
// For a long-lived token or a token that never changes, wrap it with
// NewStaticCredentialSource. For OIDC client_credentials flows, see
// the sdk/oidc sub-package.
type CredentialSource interface {
	Credential(ctx context.Context) (Credential, error)
}

// StaticCredentialSource adapts a fixed Credential to the
// CredentialSource interface. Use this to pass a long-lived token
// through the WithCredentialSource transport option; prefer the
// sugared net.WithCredential for the common case.
type StaticCredentialSource struct {
	cred Credential
}

// NewStaticCredentialSource returns a CredentialSource that always
// returns cred.
func NewStaticCredentialSource(cred Credential) *StaticCredentialSource {
	return &StaticCredentialSource{cred: cred}
}

// Credential implements CredentialSource. The context is ignored —
// a static credential needs no I/O.
func (s *StaticCredentialSource) Credential(context.Context) (Credential, error) {
	return s.cred, nil
}

// Credential identifies a client at handshake. The Kind tags the
// payload format; Bytes is opaque to the SDK — the broker's
// configured TokenVerifier (broker/internal/auth) interprets it.
//
// Use APIKeyCredential or JWTCredential for the common cases; the
// struct is exported so callers carrying credentials in their own
// types can convert without going through a constructor.
type Credential struct {
	Kind  CredentialKind
	Bytes []byte
}

// CredentialKind mirrors proto.CredentialKind. The alias keeps the
// SDK's constants in lockstep with the wire-stable numeric values.
type CredentialKind = proto.CredentialKind

// Re-exports of the wire-stable kind values so SDK callers don't
// need to import proto for the common case.
const (
	CredentialNone   = proto.CredentialNone
	CredentialAPIKey = proto.CredentialAPIKey
	CredentialJWT    = proto.CredentialJWT
)

// APIKeyCredential wraps a legacy bearer key as a Credential. Kept
// for the transition from the pre-v10 deployment shape — new
// deployments should issue JWTs via the operator's signing key and
// use JWTCredential / LoadCredentialFile.
func APIKeyCredential(key string) Credential {
	return Credential{Kind: CredentialAPIKey, Bytes: []byte(key)}
}

// JWTCredential wraps a JWT token (issued by the operator's signing
// key, typically by `holocronctl auth issue`) as a Credential.
func JWTCredential(token []byte) Credential {
	return Credential{Kind: CredentialJWT, Bytes: token}
}

// LoadCredentialFile reads a JWT from path and returns it as a
// CredentialJWT-tagged Credential. Trailing whitespace is trimmed so
// `holocronctl auth issue ... > /tmp/token` (which appends a newline)
// produces a usable credential.
//
// The function rejects clearly-invalid content — empty files and
// content without the three dot-separated JWT segments — so a
// misconfigured file surfaces here rather than as an obscure
// signature error at the broker.
func LoadCredentialFile(path string) (Credential, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Credential{}, fmt.Errorf("sdk: read credential file %q: %w", path, err)
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return Credential{}, fmt.Errorf("sdk: credential file %q is empty", path)
	}
	if strings.Count(token, ".") != 2 {
		return Credential{}, errors.New("sdk: credential file does not contain a JWT (expected three dot-separated segments)")
	}
	return JWTCredential([]byte(token)), nil
}
