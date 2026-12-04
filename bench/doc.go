// Package bench holds performance benchmarks for Holocron — the
// measured backing for CLAUDE.md's thesis that Holocron is a better
// choice than NATS JetStream for a Go-native broker.
//
// Scenarios cover produce throughput and latency across two
// transports (inproc, which is the upper bound; network, which is
// what a real deployment sees) and several record sizes. Each
// benchmark is a standard Go testing.B — run with:
//
//	make bench            # all scenarios, stdout
//	make bench-json       # machine-readable, for committed baselines
//
// The results are machine-dependent. Comparative numbers vs. NATS
// JetStream (and Redpanda, per the Wave 5 roadmap line) need a
// canonical hardware target before any baseline is committed to
// docs/bench/. Until then, this package ships the infra — the
// numbers are run-your-own.
package bench
