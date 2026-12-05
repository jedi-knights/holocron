// Package holocron ships a mirror source connector that reads a
// Holocron topic from one cluster and emits its records back into
// the local worker — the Connect framework publishes them to the
// configured target topic.
//
// Common use: cross-cluster replication for disaster recovery or
// geo-fanout. The source connector reads from the "source" cluster,
// the Connect worker writes records into the local "destination"
// cluster. One mirror source per topic.
//
// The broker stays dumb — mirroring is a Connect concern per the
// CLAUDE.md architectural rule. The source connector is one
// SourceTask per partition; each task owns its own SDK Consumer
// against the remote broker and Assigns to its partition. Offsets
// resume from the Connect framework's offset store, so a restart
// picks up at the last durably-published position.
package holocron
