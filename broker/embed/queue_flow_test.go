package embed_test

import (
	"context"
	"testing"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// TestQueueClient_Flow_CapsInflight is the slice-4 acceptance test:
// after Flow(credit=N) a consumer sees at most N concurrent
// deliveries. A Consume issued while N deliveries are already
// outstanding returns (nil, nil). Ack frees a slot so the next
// Consume succeeds.
func TestQueueClient_Flow_CapsInflight(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()

	qc, err := sdk.NewQueueClient(b.Transport(), "q", "w1")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "q"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	for i := 0; i < 4; i++ {
		if err := qc.Publish(ctx, proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	if err := qc.Flow(ctx, 2); err != nil {
		t.Fatalf("Flow: %v", err)
	}

	// Act
	d1, _ := qc.Consume(ctx)
	d2, _ := qc.Consume(ctx)
	d3, err3 := qc.Consume(ctx)

	// Assert — third is capped out even though pending has records.
	if err3 != nil {
		t.Fatalf("Consume (3rd): %v", err3)
	}
	if d1 == nil || d2 == nil {
		t.Fatalf("first two consumes: d1=%v d2=%v, want both non-nil", d1, d2)
	}
	if d3 != nil {
		t.Errorf("Consume at flow cap: got %+v, want nil", d3)
	}

	// Act — Ack frees a slot.
	if err := qc.Ack(ctx, d1.ID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	d4, err := qc.Consume(ctx)

	// Assert
	if err != nil {
		t.Fatalf("Consume after Ack: %v", err)
	}
	if d4 == nil {
		t.Error("Consume after Ack: got nil, want next message")
	}
}

// TestQueueClient_Flow_UnknownQueue verifies the error path: a
// Flow against an un-created queue surfaces an error (not silently
// no-ops).
func TestQueueClient_Flow_UnknownQueue(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	qc, err := sdk.NewQueueClient(b.Transport(), "nope", "w1")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}

	// Act
	err = qc.Flow(ctx, 5)

	// Assert
	if err == nil {
		t.Error("Flow on unknown queue: got nil, want error")
	}
}
