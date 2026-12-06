package embed_test

import (
	"context"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/sdk"
)

// TestPubSub_PublishRetained_SDK_DeliveredToLateSubscriber is the
// slice-6 acceptance: a retained publish before any subscriber
// exists is delivered to the first matching subscriber at Subscribe
// time, via the SDK + inproc transport.
func TestPubSub_PublishRetained_SDK_DeliveredToLateSubscriber(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()

	tr := b.Transport()
	if _, err := sdk.PubSubPublishRetained(ctx, tr, "status/online", []byte("1")); err != nil {
		t.Fatalf("PubSubPublishRetained: %v", err)
	}

	// Act — subscribe after the retained publish.
	got := make(chan sdk.PubSubMessage, 1)
	sub, err := sdk.NewPubSubSubscriberWithPollWindow(tr, "status/+", func(m sdk.PubSubMessage) {
		got <- m
	}, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("NewPubSubSubscriber: %v", err)
	}
	defer sub.Close()

	// Assert — subscriber receives the retained message.
	select {
	case m := <-got:
		if string(m.Payload) != "1" {
			t.Errorf("retained payload: got %q, want %q", m.Payload, "1")
		}
		if m.Topic != "status/online" {
			t.Errorf("retained topic: got %q, want %q", m.Topic, "status/online")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subscriber never received the retained message")
	}
}
