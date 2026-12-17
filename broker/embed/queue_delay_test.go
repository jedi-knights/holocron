package embed_test

import (
	"context"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// pollInterval and pollCap bound the wait in the becomes-visible test
// below. Named so the loop has a provable upper bound rather than
// spinning on wall-clock chance.
const (
	pollInterval = 10 * time.Millisecond
	pollCap      = 500 // 500 * 10ms = 5s ceiling
)

// TestQueueDelay_EndToEnd_NotVisibleBeforeDeadline is the public-surface
// acceptance test for per-message delivery delay: the delay set via
// sdk.WithDelay must traverse the SDK, the wire encoding, and the
// broker's queue overlay. Uses an hour-long delay so the assertion is
// deterministic with no sleeping.
func TestQueueDelay_EndToEnd_NotVisibleBeforeDeadline(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	qc, err := sdk.NewQueueClient(b.Transport(), "orders", "c")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "orders"}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Act
	if err := qc.Publish(ctx, proto.Record{Value: []byte("deferred")}, sdk.WithDelay(time.Hour)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d, err := qc.Consume(ctx)

	// Assert
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if d != nil {
		t.Errorf("Consume inside the delay window: got %+v, want nil", d)
	}
}

// TestQueueDelay_EndToEnd_BecomesVisible proves the deferred record is
// genuinely delivered after its (short) delay rather than merely
// withheld. The timing semantics themselves are pinned deterministically
// by the queue package's fake-clock tests; this one proves the plumbing.
func TestQueueDelay_EndToEnd_BecomesVisible(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	qc, err := sdk.NewQueueClient(b.Transport(), "orders", "c")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "orders"}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Act
	if err := qc.Publish(ctx, proto.Record{Value: []byte("soon")}, sdk.WithDelay(50*time.Millisecond)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	var got *sdk.QueueDelivery
	for range pollCap {
		d, err := qc.Consume(ctx)
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
		if d != nil {
			got = d
			break
		}
		time.Sleep(pollInterval)
	}

	// Assert
	if got == nil {
		t.Fatal("delayed record never became visible within the poll ceiling")
	}
	if want := "soon"; string(got.Record.Value) != want {
		t.Errorf("Record.Value: got %q, want %q", got.Record.Value, want)
	}
}

// TestQueueDelay_EndToEnd_NegativeRejected proves the broker rejects a
// negative delay rather than silently publishing for immediate
// delivery, so a unit-conversion bug surfaces at the call site.
func TestQueueDelay_EndToEnd_NegativeRejected(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	qc, err := sdk.NewQueueClient(b.Transport(), "orders", "c")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "orders"}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Act
	err = qc.Publish(ctx, proto.Record{Value: []byte("bad")}, sdk.WithDelay(-time.Second))

	// Assert
	if err == nil {
		t.Fatal("Publish with a negative delay: got nil error, want rejection")
	}
}
