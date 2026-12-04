package embed_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// Wire-path end-to-end for PR G: a remote client creating a topic
// with Compacted:true must land that flag in the broker's registry.
// Idempotent-create: a second CreateTopic for the same name returns
// sdk.ErrTopicExists, not a wire panic or generic error.
func TestEmbed_CreateTopicOverWire_CarriesCompactedFlag(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	tr, err := holocronnet.Dial(addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer tr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Act
	if err := tr.CreateTopic(ctx, sdk.TopicSpec{
		Name: "kv-ish", PartitionCount: 1, Compacted: true,
	}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	// Assert: the broker's registry reflects Compacted=true.
	var got bool
	for _, cfg := range b.Topics() {
		if cfg.Name == "kv-ish" {
			got = cfg.Compacted
			break
		}
	}
	if !got {
		t.Error("broker registry does not have Compacted=true for kv-ish")
	}

	// A second CreateTopic for the same name must return
	// sdk.ErrTopicExists (not a generic protocol error).
	err = tr.CreateTopic(ctx, sdk.TopicSpec{
		Name: "kv-ish", PartitionCount: 1, Compacted: true,
	})
	if err == nil {
		t.Fatal("second CreateTopic should error")
	}
	if !errors.Is(err, sdk.ErrTopicExists) {
		t.Errorf("err = %v, want sdk.ErrTopicExists", err)
	}
}
