// Package kv is Holocron's key-value layer on top of a compacted
// topic — a JetStream-shape Get/Put/Delete API for Go programs that
// embed a Holocron broker.
//
// Each bucket is a compacted topic named kv.<bucket>. Puts and Deletes
// append records; Delete is a tombstone (nil value) that the broker's
// compactor eventually drops. Get serves from a client-side map
// materialized on first access and kept in sync with this bucket
// handle's own writes. Refresh() re-materializes to pick up writes
// from other handles or processes.
//
// Freshness: each bucket can register one or more Watchers that
// stream Updates (Put / Delete + Revision) from the point Watch()
// was called. A watcher applies each observed update to the bucket's
// cache before emitting on the channel, so Get stays fresh from any
// watcher goroutine. Watchers are forward-only in the MVP — they do
// not replay history; use Refresh() to seed state alongside Watch
// for the snapshot+stream pattern. Overrun signaling (what dropped
// when a slow consumer fills the 64-entry buffer) is a known
// follow-up — Refresh after a suspected drop is the recovery path.
//
// Manager accepts any sdk.Transport — inproc (via broker.Transport())
// or a network transport from sdk/net.Dial. Buckets carry no
// embed-level dependency, so a kv client can run in the same process
// as the broker or across the network with identical semantics.
package kv
