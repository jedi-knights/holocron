package audit_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/audit"
)

type captureEmitter struct {
	mu     sync.Mutex
	events []audit.Event
	err    error
}

func (c *captureEmitter) Emit(_ context.Context, e audit.Event) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	c.events = append(c.events, e)
	return nil
}

func (c *captureEmitter) snapshot() []audit.Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]audit.Event, len(c.events))
	copy(out, c.events)
	return out
}

func newClock(start time.Time) (func() time.Time, func(d time.Duration)) {
	var mu sync.Mutex
	now := start
	return func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}, func(d time.Duration) {
			mu.Lock()
			defer mu.Unlock()
			now = now.Add(d)
		}
}

func TestAggregator_CountTriggerClosesWindow(t *testing.T) {
	em := &captureEmitter{}
	now, _ := newClock(time.Unix(1_700_000_000, 0).UTC())
	agg := audit.NewAggregator(audit.AggregatorConfig{
		WindowMessages: 3,
		Emitter:        em,
		Now:            now,
	})

	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := agg.Record(ctx, audit.Sample{
			Tenant: "t", Topic: "orders", Bytes: 10,
			Direction: audit.DirectionPublish, ActorID: "svc-1",
		}); err != nil {
			t.Fatalf("Record: %v", err)
		}
	}
	got := em.snapshot()
	if len(got) != 1 {
		t.Fatalf("emitted events = %d, want 1 (count trigger)", len(got))
	}
	assertAggregatedEvent(t, got[0], audit.EventTypeMessagePublished, 3, 30)
}

func TestAggregator_TimeTriggerClosesWindow(t *testing.T) {
	em := &captureEmitter{}
	now, advance := newClock(time.Unix(1_700_000_000, 0).UTC())
	agg := audit.NewAggregator(audit.AggregatorConfig{
		WindowDuration: 10 * time.Second,
		WindowMessages: 1_000_000, // count trigger inert
		Emitter:        em,
		Now:            now,
	})

	ctx := context.Background()
	// First sample opens the window.
	if err := agg.Record(ctx, audit.Sample{
		Tenant: "t", Topic: "orders", Bytes: 5, Direction: audit.DirectionPublish,
	}); err != nil {
		t.Fatal(err)
	}
	if len(em.snapshot()) != 0 {
		t.Fatal("expected no emission yet")
	}
	// Advance past the window; the next sample triggers close.
	advance(11 * time.Second)
	if err := agg.Record(ctx, audit.Sample{
		Tenant: "t", Topic: "orders", Bytes: 7, Direction: audit.DirectionPublish,
	}); err != nil {
		t.Fatal(err)
	}
	got := em.snapshot()
	if len(got) != 1 {
		t.Fatalf("emitted events = %d, want 1 (time trigger)", len(got))
	}
	// Both samples (the one that opened the window and the one that
	// closed it) are folded into the same event.
	assertAggregatedEvent(t, got[0], audit.EventTypeMessagePublished, 2, 12)
}

func TestAggregator_SeparatesConsumerGroups(t *testing.T) {
	em := &captureEmitter{}
	now, _ := newClock(time.Unix(1_700_000_000, 0).UTC())
	agg := audit.NewAggregator(audit.AggregatorConfig{
		WindowMessages: 1,
		Emitter:        em,
		Now:            now,
	})

	ctx := context.Background()
	for _, grp := range []string{"g-a", "g-b"} {
		if err := agg.Record(ctx, audit.Sample{
			Tenant: "t", Topic: "orders", Bytes: 5,
			Direction: audit.DirectionConsume, ConsumerGroup: grp,
		}); err != nil {
			t.Fatal(err)
		}
	}
	got := em.snapshot()
	if len(got) != 2 {
		t.Fatalf("emitted events = %d, want 2 (one per consumer group)", len(got))
	}
	seen := map[string]bool{}
	for _, ev := range got {
		if ev.Attrs["consumer_group"] == nil {
			t.Error("consume event missing consumer_group in attrs")
		}
		seen[ev.Attrs["consumer_group"].(string)] = true
	}
	if !seen["g-a"] || !seen["g-b"] {
		t.Errorf("expected both consumer groups; got %v", seen)
	}
}

func TestAggregator_OperatorEmptyTenantIsNoOp(t *testing.T) {
	em := &captureEmitter{}
	agg := audit.NewAggregator(audit.AggregatorConfig{Emitter: em, WindowMessages: 1})
	if err := agg.Record(context.Background(), audit.Sample{
		Tenant: "", Topic: "orders", Direction: audit.DirectionPublish,
	}); err != nil {
		t.Fatalf("Record: %v", err)
	}
	if len(em.snapshot()) != 0 {
		t.Error("operator-path samples (empty tenant) must not emit")
	}
}

func TestAggregator_CloseFlushesInFlightWindows(t *testing.T) {
	em := &captureEmitter{}
	now, _ := newClock(time.Unix(1_700_000_000, 0).UTC())
	agg := audit.NewAggregator(audit.AggregatorConfig{
		WindowDuration: time.Hour, // time trigger inert in test
		WindowMessages: 1_000,     // count trigger inert
		Emitter:        em,
		Now:            now,
	})
	ctx := context.Background()
	_ = agg.Record(ctx, audit.Sample{Tenant: "t", Topic: "a", Bytes: 1, Direction: audit.DirectionPublish})
	_ = agg.Record(ctx, audit.Sample{Tenant: "t", Topic: "b", Bytes: 2, Direction: audit.DirectionPublish})

	if err := agg.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if n := len(em.snapshot()); n != 2 {
		t.Fatalf("Close emitted %d events, want 2", n)
	}
}

func TestAggregator_EmitterErrorSurfacesOnRecord(t *testing.T) {
	em := &captureEmitter{err: errors.New("postgres down")}
	now, _ := newClock(time.Unix(1_700_000_000, 0).UTC())
	agg := audit.NewAggregator(audit.AggregatorConfig{
		WindowMessages: 1,
		Emitter:        em,
		Now:            now,
	})
	err := agg.Record(context.Background(), audit.Sample{
		Tenant: "t", Topic: "x", Bytes: 1, Direction: audit.DirectionPublish,
	})
	if err == nil {
		t.Fatal("expected Record to surface emitter error")
	}
}

func TestAggregator_IsConcurrencySafe(t *testing.T) {
	em := &captureEmitter{}
	agg := audit.NewAggregator(audit.AggregatorConfig{
		WindowMessages: 100, // close every 100 samples
		Emitter:        em,
	})
	ctx := context.Background()
	const goroutines = 10
	const perG = 100
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				_ = agg.Record(ctx, audit.Sample{
					Tenant: "t", Topic: "orders", Bytes: 1,
					Direction: audit.DirectionPublish,
				})
			}
		}()
	}
	wg.Wait()
	_ = agg.Close(ctx)
	got := em.snapshot()
	var total int64
	for _, ev := range got {
		total += ev.Attrs["message_count"].(int64)
	}
	if total != goroutines*perG {
		t.Errorf("total message_count = %d, want %d", total, goroutines*perG)
	}
}

func assertAggregatedEvent(t *testing.T, got audit.Event, wantType string, wantCount, wantBytes int64) {
	t.Helper()
	if got.EventType != wantType {
		t.Errorf("EventType: want %q, got %q", wantType, got.EventType)
	}
	if got.Attrs["message_count"] != wantCount {
		t.Errorf("message_count: want %d, got %v", wantCount, got.Attrs["message_count"])
	}
	if got.Attrs["payload_bytes"] != wantBytes {
		t.Errorf("payload_bytes: want %d, got %v", wantBytes, got.Attrs["payload_bytes"])
	}
	if got.Attrs["window_start_ms"] == nil || got.Attrs["window_end_ms"] == nil {
		t.Error("window bounds missing in attrs")
	}
}
