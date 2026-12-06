// Package queue implements the queue model that overlays on top of
// Holocron's durable log tier (see docs/multimodel/decisions/0003-queue-as-overlay-on-log.md).
//
// A queue is a named destination where publishers send messages and
// competing consumers pull them one at a time, ack or nack each
// delivery, and (in later slices) get redelivery on timeout plus
// dead-lettering after a configured max delivery count.
//
// This package is intentionally scoped to the queue overlay primitive —
// delivery state, ack semantics, redelivery, dead-letter. Message body
// storage flows through the existing Store interface (slice 4 integrates
// the two). Slice 1 is self-contained in-memory: Publish/Consume/Ack/
// Nack with no persistence, no visibility timeout, no DLQ.
//
// Milestone 1 scope: see docs/multimodel/roadmap.md#milestone-1.
package queue
