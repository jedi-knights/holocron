// Package pubsub implements the ephemeral pub/sub tier of the
// multi-model broker (see docs/multimodel/architecture.md Option C).
//
// A Router owns an in-memory subject tree keyed on topic levels,
// with MQTT 5.0-style wildcard matching: '+' matches one level and
// '#' matches zero or more trailing levels. Publishes walk the tree
// and deliver to every matching subscriber's callback.
//
// This package is deliberately scoped to the routing primitive — no
// wire protocol, no SDK, no server integration. Later M2 slices add
// wire ops (slice 3), server dispatch (slice 4), SDK client (slice 5),
// and CLI (slice 6).
//
// Non-goals still outstanding for the pub/sub model after this slice:
//   - durable sessions + QoS 1 (Milestone 3)
//   - MQTT wire adapter (Milestone 4)
//   - retained messages (Milestone 3)
package pubsub
