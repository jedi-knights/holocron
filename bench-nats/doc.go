// Package nats_bench runs the same produce scenarios as the main
// Holocron bench, but against a NATS JetStream broker. The purpose
// is a side-by-side comparison on a single workstation — not a
// published benchmark result — to see where Holocron stands on the
// axes that CLAUDE.md's thesis names.
//
// # Running
//
// Start a NATS JetStream broker outside the bench:
//
//	docker run -d --rm --name bench-nats -p 4222:4222 nats:2.10 -js
//
// Then from the repo root:
//
//	make bench-vs-nats
//
// The bench connects to 127.0.0.1:4222 by default; override with
// NATS_URL. Teardown is the user's responsibility (docker stop
// bench-nats).
//
// # What is being compared
//
// The NATS side uses a single JetStream stream with one subject —
// the closest JetStream shape to Holocron's one-topic-one-partition.
// Publishes are synchronous (per-message ack), which matches
// Holocron's Publish semantics. Both sides measure the same four
// record sizes.
//
// Numbers from this bench are workstation-specific. See
// docs/bench/vs-nats.md for the methodology and a snapshot from one
// hardware target; neither is a canonical baseline.
package nats_bench
