// Package session implements the ClientID-keyed session primitive
// that pub/sub QoS 1 (M3 slice 3) and durable client reconnect
// (M3 slice 5's disk persistence) are built on. Shaped by ADR-0005:
// per-session expiry is an orthogonal knob to per-topic retention.
//
// A Session is a broker-side object identified by a client-chosen
// Client ID and declared ExpiryInterval. While a client is attached
// (Acquire → Release pair), the session's ExpiresAt is zero. When
// the client detaches (Release), ExpiresAt is stamped and the Sweep
// path will evict the session on its next call past that instant.
//
// Non-goals for slice 1:
//   - persistence to disk (slice 5)
//   - integration with pub/sub durable buffers (slice 3)
//   - integration with queue consumer state (slice 4)
//   - wire protocol surface (slice 6)
package session
