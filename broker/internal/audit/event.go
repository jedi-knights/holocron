// Package audit emits ADR-0018-shaped events from the broker's wire
// surface. Scope for Phase 1 (architecture ADR-0006 §2-§3): four
// event types — topic.created, topic.deleted, and the aggregated
// message.published / message.consumed pair — with per-window
// aggregation on the chatty pair.
//
// Events land in the shared `audit_events` Postgres table that
// identity-platform-go's eight services already write to, so
// jk-metering polls them without a schema change. Field shape is
// JSON-compatible with go-platform/audit.Event — the metering shim
// does not care which Go module minted the row, only that the
// payload JSON matches ADR-0018.
//
// This package deliberately does NOT take `go-platform/audit` as a
// dependency: broker/go.mod is on go 1.23 and go-platform requires
// 1.26. Adopting the dep is a follow-up when the broker's Go
// directive bumps. The wire contract stays identical in the
// meantime.
package audit

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"time"

	"github.com/oklog/ulid/v2"
)

// SchemaVersion matches go-platform/audit.SchemaVersion so the
// payload JSON this package emits is interchangeable with events
// minted by the rest of the fleet.
const SchemaVersion = "1.0"

// Known event types the broker emits per ADR-0006 §2. Exported so
// tests and the aggregator refer to the same strings.
const (
	EventTypeTopicCreated     = "broker.topic.created"
	EventTypeTopicDeleted     = "broker.topic.deleted"
	EventTypeMessagePublished = "broker.message.published"
	EventTypeMessageConsumed  = "broker.message.consumed"
)

// ActorType values. Field-compatible with go-platform/audit so the
// JSON payload matches.
const (
	ActorTypeService = "service"
	ActorTypeAgent   = "agent"
	ActorTypeUser    = "user"
)

// ResourceKind value used by every broker event. ADR-0018 keeps
// this open; "broker_topic" is the broker's additions.
const ResourceKindBrokerTopic = "broker_topic"

// Decision values.
const (
	DecisionAllow = "allow"
	DecisionDeny  = "deny"
)

// Service is the audit-stream service identifier for broker-origin
// events. Matches the ADR-0006 recommendation (jk-holocron is the
// Fly app the broker runs under).
const Service = "jk-holocron"

// Event is the ADR-0018 envelope. JSON field tags match
// go-platform/audit.Event byte-for-byte so jk-metering's poll loop
// consumes broker-emitted rows without a schema change.
type Event struct {
	SchemaVersion  string         `json:"schema_version"`
	EventID        string         `json:"event_id"`
	EventType      string         `json:"event_type"`
	Timestamp      time.Time      `json:"timestamp"`
	Service        string         `json:"service"`
	ActorType      string         `json:"actor_type"`
	ActorID        string         `json:"actor_id"`
	SubjectID      string         `json:"subject_id,omitempty"`
	ClientID       string         `json:"client_id,omitempty"`
	Resource       string         `json:"resource"`
	ResourceKind   string         `json:"resource_kind,omitempty"`
	ResourceID     string         `json:"resource_id,omitempty"`
	ResourceParent string         `json:"resource_parent,omitempty"`
	ResourcePath   string         `json:"resource_path,omitempty"`
	Action         string         `json:"action"`
	Decision       string         `json:"decision"`
	Attrs          map[string]any `json:"attrs,omitempty"`
}

// NewEventID returns a fresh ULID as a string. ULIDs are globally
// unique and lexicographically time-ordered — jk-metering relies on
// the ordering when batching unconsumed rows, and uses the id as
// Lago's transaction_id for end-to-end idempotency.
func NewEventID() string {
	ms := ulid.Timestamp(time.Now())
	id, err := ulid.New(ms, rand.Reader)
	if err != nil {
		// crypto/rand failing is effectively unrecoverable; panic
		// here matches the behavior upstream in go-platform/audit's
		// emitter (which also uses crypto/rand).
		panic(fmt.Sprintf("audit: mint ULID: %v", err))
	}
	return id.String()
}

// JSON encodes the event as the payload column value jk-metering
// reads. Exported so tests can assert the exact bytes land in
// Postgres without round-tripping through the sink.
func (e Event) JSON() ([]byte, error) {
	if e.SchemaVersion == "" {
		e.SchemaVersion = SchemaVersion
	}
	return json.Marshal(e)
}
