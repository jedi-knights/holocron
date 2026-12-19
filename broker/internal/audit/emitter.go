// emitter.go wires Event minting to persistence. The default
// Emitter defaults the envelope (SchemaVersion, EventID, Timestamp),
// validates, and hands off to a Sink.
package audit

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Emitter accepts a validated Event and forwards it to the
// configured Sink. Implementations are safe for concurrent use.
//
// The broker's per-connection goroutines emit in parallel; the
// Sink must tolerate concurrent calls.
type Emitter interface {
	Emit(ctx context.Context, e Event) error
}

// Sink is the leaf port each transport implements. The Emitter has
// already validated and defaulted the envelope by the time Sink is
// called.
type Sink interface {
	Sink(ctx context.Context, e Event) error
}

// NopEmitter discards every event. Returned by NewEmitter when the
// composition root supplies a nil sink — useful for tests and for
// operator deployments that have not configured HOLOCRON_AUDIT_DSN
// (the ADR-0006 §3 "audit emission disabled" path).
type NopEmitter struct{}

// Emit satisfies Emitter. Always nil.
func (NopEmitter) Emit(context.Context, Event) error { return nil }

// emitter is the default Emitter. Validates, defaults, fans out to
// one Sink. A multi-sink setup (e.g. durable Postgres + stderr
// mirror) is a composition-root concern — compose at that layer, not
// here.
type emitter struct {
	sink Sink
}

// NewEmitter returns an Emitter wrapping sink. A nil sink yields a
// NopEmitter so composition-root failures (DSN absent, Postgres
// unreachable at startup) degrade to "no audit" rather than panic
// on every request. Operators see the choice via a one-line log at
// startup.
func NewEmitter(sink Sink) Emitter {
	if sink == nil {
		return NopEmitter{}
	}
	return &emitter{sink: sink}
}

// Emit defaults SchemaVersion, EventID, and Timestamp when the
// caller left them zero; validates the envelope; then calls Sink.
// Returns ErrInvalidEvent wrapped with the first contract
// violation.
func (e *emitter) Emit(ctx context.Context, ev Event) error {
	if ev.SchemaVersion == "" {
		ev.SchemaVersion = SchemaVersion
	}
	if ev.EventID == "" {
		ev.EventID = NewEventID()
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	if err := ev.validate(); err != nil {
		return err
	}
	return e.sink.Sink(ctx, ev)
}

// ErrInvalidEvent is returned when Event.validate rejects an event.
// Callers use errors.Is to distinguish validation from transport
// failure.
var ErrInvalidEvent = errors.New("audit: invalid event")

// validate enforces the fields ADR-0018 marks required. Field list
// matches go-platform/audit's Validate so events this package emits
// round-trip through jk-metering unchanged.
func (ev *Event) validate() error {
	checks := []struct {
		value, name string
	}{
		{ev.EventID, "event_id"},
		{ev.EventType, "event_type"},
		{ev.Service, "service"},
		{ev.ActorType, "actor_type"},
		{ev.ActorID, "actor_id"},
		{ev.Resource, "resource"},
		{ev.Action, "action"},
		{ev.Decision, "decision"},
	}
	for _, c := range checks {
		if c.value == "" {
			return fmt.Errorf("%w: %s is required", ErrInvalidEvent, c.name)
		}
	}
	if ev.Timestamp.IsZero() {
		return fmt.Errorf("%w: timestamp is required", ErrInvalidEvent)
	}
	return nil
}
