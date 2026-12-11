// Package sdk is the public Go client for the holocron broker.
//
// The core sdk package defines the Producer and Consumer surfaces,
// the Transport interface they talk to, and credential types used at
// handshake. Concrete transports and auth helpers live in
// sub-packages:
//
//   - sdk/net — network Transport over the wire v1 TCP protocol,
//     used against a standalone holocrond daemon.
//   - sdk/oidc — CredentialSource that fetches RS256 access tokens
//     via OAuth 2.0 client_credentials with the RFC 8707 resource
//     indicator. Pair with net.WithCredentialSource to let short-
//     lived tokens refresh transparently across reconnects.
//
// For in-process embedding, construct a broker through
// github.com/jedi-knights/holocron/broker/embed and pass the result
// of broker.Transport() to sdk.NewProducer / sdk.NewConsumer — no
// sub-package needed.
//
// SDK code may import only github.com/jedi-knights/holocron/proto.
// It must never reach into broker internals.
package sdk
