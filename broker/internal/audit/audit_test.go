package audit_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/audit"
)

type fakeSink struct {
	events []audit.Event
	err    error
}

func (f *fakeSink) Sink(_ context.Context, e audit.Event) error {
	if f.err != nil {
		return f.err
	}
	f.events = append(f.events, e)
	return nil
}

func TestEmitter_DefaultsSchemaAndTimestamp(t *testing.T) {
	sink := &fakeSink{}
	em := audit.NewEmitter(sink)

	err := em.Emit(context.Background(), audit.Event{
		EventType: audit.EventTypeTopicCreated,
		Service:   audit.Service,
		ActorType: audit.ActorTypeService,
		ActorID:   "svc-1",
		Resource:  "broker:topic:acme/orders",
		Action:    "create",
		Decision:  audit.DecisionAllow,
	})
	if err != nil {
		t.Fatalf("Emit: %v", err)
	}
	if len(sink.events) != 1 {
		t.Fatalf("sink events = %d, want 1", len(sink.events))
	}
	got := sink.events[0]
	if got.SchemaVersion != audit.SchemaVersion {
		t.Errorf("SchemaVersion: want %q, got %q", audit.SchemaVersion, got.SchemaVersion)
	}
	if got.EventID == "" {
		t.Error("EventID: want non-empty (ULID), got empty")
	}
	if got.Timestamp.IsZero() {
		t.Error("Timestamp: want non-zero")
	}
}

func TestEmitter_ValidationRejectsMissingRequired(t *testing.T) {
	em := audit.NewEmitter(&fakeSink{})
	// EventType missing.
	err := em.Emit(context.Background(), audit.Event{
		Service: audit.Service, ActorType: audit.ActorTypeService, ActorID: "a",
		Resource: "r", Action: "x", Decision: audit.DecisionAllow,
	})
	if !errors.Is(err, audit.ErrInvalidEvent) {
		t.Fatalf("err = %v, want ErrInvalidEvent", err)
	}
}

func TestNopEmitter_IsSafeWithNilSink(t *testing.T) {
	em := audit.NewEmitter(nil)
	err := em.Emit(context.Background(), audit.Event{})
	if err != nil {
		t.Fatalf("NopEmitter must not error; got %v", err)
	}
}

func TestEvent_JSONMatchesADR0018FieldNames(t *testing.T) {
	ev := audit.Event{
		EventID:        "01HPKX",
		EventType:      audit.EventTypeMessagePublished,
		Timestamp:      time.Unix(1_700_000_000, 0).UTC(),
		Service:        audit.Service,
		ActorType:      audit.ActorTypeService,
		ActorID:        "svc-1",
		SubjectID:      "tenant-1",
		Resource:       "broker:topic:tenant-1/orders",
		ResourceKind:   audit.ResourceKindBrokerTopic,
		ResourceID:     "orders",
		ResourceParent: "tenant-1",
		ResourcePath:   "tenant-1/orders",
		Action:         "publish",
		Decision:       audit.DecisionAllow,
		Attrs: map[string]any{
			"message_count": 42,
			"payload_bytes": 1024,
		},
	}
	raw, err := ev.JSON()
	if err != nil {
		t.Fatalf("JSON: %v", err)
	}
	var round map[string]any
	if err := json.Unmarshal(raw, &round); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	// Spot-check the lower_snake_case field tags that jk-metering
	// filters on — a breaking rename here would silently stop
	// billing.
	for _, field := range []string{"event_id", "event_type", "service", "actor_type", "actor_id", "subject_id", "resource", "resource_kind", "resource_parent", "resource_path", "action", "decision", "attrs"} {
		if _, ok := round[field]; !ok {
			t.Errorf("payload missing field %q (got keys: %v)", field, keysOf(round))
		}
	}
}

func keysOf(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestNewEventID_ULIDsAreDistinct(t *testing.T) {
	a, b := audit.NewEventID(), audit.NewEventID()
	if a == b {
		t.Fatalf("expected distinct ULIDs, got %q == %q", a, b)
	}
	if len(a) != 26 {
		t.Errorf("ULID length = %d, want 26", len(a))
	}
}
