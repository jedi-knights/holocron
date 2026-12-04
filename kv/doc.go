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
// MVP freshness note: live watch-based updates are not in this
// package yet (blocked on a separate consumer-pump bug around offset
// gaps left by compaction). Buckets are consistent with their own
// writes; cross-handle writes are visible only after Refresh.
//
// This package is embed-coupled for the MVP. A network-accessible KV
// Manager (over sdk/net.Transport) lands once the wire protocol and
// SDK CreateTopic surface expose the Compacted flag.
package kv
