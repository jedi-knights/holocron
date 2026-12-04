// Package redpanda_bench runs the same produce scenarios as the
// main Holocron bench, but against a Redpanda broker. Purpose is a
// side-by-side comparison on a single workstation — same shape as
// bench-nats.
//
// # Running
//
// Start a Redpanda broker outside the bench:
//
//	scripts/start-redpanda.sh
//
// Then from the repo root:
//
//	make bench-vs-redpanda
//
// The bench connects to 127.0.0.1:9092 by default; override with
// REDPANDA_BROKERS (comma-separated). Teardown is the user's
// responsibility (scripts/start-redpanda.sh stop).
//
// # What is being compared
//
// A single-partition topic matches Holocron's one-topic-one-
// partition shape. Publishes are synchronous with acks=all (Kafka
// semantics), which maps cleanly to Holocron's Publish per-record
// ack. Both sides use the same four record sizes. The Kafka client
// is twmb/franz-go — a zero-dep, zero-CGo Go Kafka client with good
// production-grade performance.
//
// Numbers from this bench are workstation-specific. See
// docs/bench/vs-redpanda.md for the methodology and a snapshot.
package redpanda_bench
