package events_test

import (
	"sync"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/events"
)

func TestBus_PublishDeliversToAllSubscribers(t *testing.T) {
	// Arrange
	bus := events.NewBus()
	ch1, unsub1 := bus.Subscribe()
	ch2, unsub2 := bus.Subscribe()
	t.Cleanup(unsub1)
	t.Cleanup(unsub2)

	// Act
	bus.Publish(events.Event{Kind: events.KindTopicCreated, Topic: "x"})

	// Assert — both subscribers see the event within a short wait.
	for i, ch := range []<-chan events.Event{ch1, ch2} {
		select {
		case ev := <-ch:
			if ev.Topic != "x" {
				t.Errorf("subscriber %d: topic=%q, want x", i, ev.Topic)
			}
			if ev.Kind != events.KindTopicCreated {
				t.Errorf("subscriber %d: kind=%q, want topic.created", i, ev.Kind)
			}
			if ev.Timestamp.IsZero() {
				t.Errorf("subscriber %d: timestamp is zero", i)
			}
		case <-time.After(time.Second):
			t.Errorf("subscriber %d: no event delivered", i)
		}
	}
}

func TestBus_UnsubscribeClosesChannel(t *testing.T) {
	// Arrange
	bus := events.NewBus()
	ch, unsub := bus.Subscribe()

	// Act
	unsub()

	// Assert — channel closed, receive returns the zero value with ok=false.
	select {
	case _, ok := <-ch:
		if ok {
			t.Error("expected channel closed, got value")
		}
	case <-time.After(time.Second):
		t.Error("channel not closed after unsubscribe")
	}

	// Further Publish does not panic and does not deliver to
	// unsubscribed channels.
	bus.Publish(events.Event{Kind: events.KindTopicDeleted, Topic: "x"})
	if got := bus.SubscriberCount(); got != 0 {
		t.Errorf("subscriber count after unsub: got %d, want 0", got)
	}
}

func TestBus_SlowSubscriberDropsEvents(t *testing.T) {
	// Arrange — subscribe but never drain. Publish > buffer events.
	bus := events.NewBus()
	_, unsub := bus.Subscribe()
	t.Cleanup(unsub)

	// Act — publish 1000 events, far more than the 64-buffer. The
	// publisher must not block.
	done := make(chan struct{})
	go func() {
		for i := 0; i < 1000; i++ {
			bus.Publish(events.Event{Kind: events.KindTopicCreated, Topic: "x"})
		}
		close(done)
	}()

	// Assert — Publish completes without blocking.
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Publish blocked when subscriber buffer was full")
	}
	// Dropped counter is non-zero.
	if got := bus.DroppedEvents(); got == 0 {
		t.Error("expected DroppedEvents > 0 when subscriber never drained")
	}
}

func TestBus_NilReceiverIsSafe(t *testing.T) {
	// Arrange — a nil bus represents the "events not wired"
	// configuration.
	var bus *events.Bus

	// Act + Assert — every method returns a safe zero value without
	// panicking.
	bus.Publish(events.Event{Kind: events.KindTopicCreated, Topic: "x"})
	ch, unsub := bus.Subscribe()
	if ch != nil {
		t.Error("nil bus: expected nil channel")
	}
	unsub() // must not panic
	if got := bus.SubscriberCount(); got != 0 {
		t.Errorf("nil bus SubscriberCount: got %d, want 0", got)
	}
	if got := bus.DroppedEvents(); got != 0 {
		t.Errorf("nil bus DroppedEvents: got %d, want 0", got)
	}
}

func TestBus_ConcurrentPublishAndSubscribe(t *testing.T) {
	// Arrange — stress test under -race for subscribe/unsubscribe
	// races with Publish. Many goroutines subscribing, draining,
	// and unsubscribing while another publishes.
	bus := events.NewBus()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				ch, unsub := bus.Subscribe()
				// Drain a few events (or time out) then unsubscribe.
				timer := time.NewTimer(5 * time.Millisecond)
				for draining := true; draining; {
					select {
					case <-ch:
					case <-timer.C:
						draining = false
					}
				}
				timer.Stop()
				unsub()
			}
		}()
	}

	publisher := make(chan struct{})
	go func() {
		defer close(publisher)
		for i := 0; i < 1000; i++ {
			bus.Publish(events.Event{Kind: events.KindTopicCreated, Topic: "x"})
		}
	}()
	<-publisher
	close(stop)
	wg.Wait()

	// Assert — no deadlock (test finishes), no leaked subscribers.
	if got := bus.SubscriberCount(); got != 0 {
		t.Errorf("post-stress SubscriberCount: got %d, want 0", got)
	}
}
