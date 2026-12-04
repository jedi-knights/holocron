// Package object is Holocron's blob store on top of a compacted topic.
// Objects are chunked into fixed-size records keyed by (object, chunk
// index) and accompanied by a metadata record that carries the
// object's size and chunk count. Put writes all chunks first and the
// metadata record last — readers that consult the materialized index
// either see the whole object or none of it.
//
// Each bucket is one compacted topic named object.<bucket>. Two
// record kinds share the topic, distinguished by the
// holocron.object.kind header: "meta" (keyed by obj:<name>, value
// = encoded ObjectInfo) and "chunk" (keyed by obj:<name>/<index>,
// value = chunk bytes). Compaction naturally keeps the latest
// metadata per object and the latest chunk per (object, index).
//
// MVP freshness: metadata and chunk-offset index are materialized
// on first Get and refreshed by a background Watcher. Get streams
// chunks from the topic via sdk.Transport.Fetch — chunk bodies are
// never held in memory by the Manager. Deferred follow-ups: List,
// Info-only read, chunk GC for deleted objects, digest verification,
// resumable Put/Get, multi-partition routing, tunable default chunk
// size.
package object
