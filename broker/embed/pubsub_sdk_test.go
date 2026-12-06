package embed_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/sdk"
)

// TestPubSubSDK_PublishSubscribe is the slice-5 acceptance test:
// a PubSubSubscriber receives messages that sdk.PubSubPublish
// sends — end-to-end across the SDK + inproc + server-less path.
func TestPubSubSDK_PublishSubscribe(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()

	var (
		mu   sync.Mutex
		seen [][]byte
	)
	sub, err := sdk.NewPubSubSubscriberWithPollWindow(b.Transport(), "orders/#", func(m sdk.PubSubMessage) {
		mu.Lock()
		seen = append(seen, append([]byte(nil), m.Payload...))
		mu.Unlock()
	}, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("NewPubSubSubscriber: %v", err)
	}
	defer sub.Close()

	// Act — publish three matching messages.
	ctx := context.Background()
	for _, p := range [][]byte{[]byte("a"), []byte("b"), []byte("c")} {
		if _, err := sdk.PubSubPublish(ctx, b.Transport(), "orders/us", p); err != nil {
			t.Fatalf("PubSubPublish: %v", err)
		}
	}

	// Assert — all three reach the subscriber within a bounded wait.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(seen)
		mu.Unlock()
		if n >= 3 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 3 {
		t.Fatalf("subscriber saw %d messages, want 3", len(seen))
	}
	for i, want := range []string{"a", "b", "c"} {
		if string(seen[i]) != want {
			t.Errorf("seen[%d]: got %q, want %q", i, seen[i], want)
		}
	}
}

// TestPubSubSDK_PublishReturnsDeliveredCount verifies the fan-out
// count flows back to the SDK caller.
func TestPubSubSDK_PublishReturnsDeliveredCount(t *testing.T) {
	// Arrange — two subscribers on overlapping filters.
	b := embed.NewMemory()
	defer b.Close()
	ctx := context.Background()

	s1, err := sdk.NewPubSubSubscriberWithPollWindow(b.Transport(), "events/+", noopPubSubHandler, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	s2, err := sdk.NewPubSubSubscriberWithPollWindow(b.Transport(), "#", noopPubSubHandler, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	// Act
	n, err := sdk.PubSubPublish(ctx, b.Transport(), "events/signup", []byte("x"))
	if err != nil {
		t.Fatal(err)
	}

	// Assert
	if n != 2 {
		t.Errorf("Delivered: got %d, want 2", n)
	}
}

// TestPubSubSDK_Close_StopsDelivery proves the lifecycle: after
// Close the subscriber no longer receives messages (the subscription
// is removed from the broker's router).
func TestPubSubSDK_Close_StopsDelivery(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	ctx := context.Background()

	var count atomic.Int32
	sub, err := sdk.NewPubSubSubscriberWithPollWindow(b.Transport(), "t", func(sdk.PubSubMessage) {
		count.Add(1)
	}, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sdk.PubSubPublish(ctx, b.Transport(), "t", []byte("1")); err != nil {
		t.Fatal(err)
	}
	// Wait for first delivery.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if count.Load() == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := count.Load(); got != 1 {
		t.Fatalf("pre-Close hits: got %d, want 1", got)
	}

	// Act
	if err := sub.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Give the broker a moment to register the unsubscribe; then
	// publish again — Delivered must be zero.
	time.Sleep(50 * time.Millisecond)
	delivered, err := sdk.PubSubPublish(ctx, b.Transport(), "t", []byte("2"))
	if err != nil {
		t.Fatal(err)
	}

	// Assert
	if delivered != 0 {
		t.Errorf("post-Close delivered: got %d, want 0", delivered)
	}
	if got := count.Load(); got != 1 {
		t.Errorf("post-Close hits: got %d, want 1 (no additional delivery)", got)
	}
}

func noopPubSubHandler(sdk.PubSubMessage) {}
