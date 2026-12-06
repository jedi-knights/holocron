package embed_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// TestQueueClient_EndToEnd_Publish_Consume_Ack is the slice-6 acceptance
// test: a QueueClient against an embed.Broker can publish a record,
// consume it, ack it, and a subsequent consume finds nothing.
func TestQueueClient_EndToEnd_Publish_Consume_Ack(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()

	qc, err := sdk.NewQueueClient(b.Transport(), "orders", "worker-1")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "orders"}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Act — publish, consume, ack.
	if err := qc.Publish(ctx, proto.Record{Value: []byte("hello")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d, err := qc.Consume(ctx)
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if d == nil {
		t.Fatal("Consume: got nil, want delivery")
	}
	if got, want := string(d.Record.Value), "hello"; got != want {
		t.Errorf("Record.Value: got %q, want %q", got, want)
	}
	if err := qc.Ack(ctx, d.ID); err != nil {
		t.Fatalf("Ack: %v", err)
	}

	// Assert — queue is now empty.
	d2, err := qc.Consume(ctx)
	if err != nil {
		t.Fatalf("second Consume: %v", err)
	}
	if d2 != nil {
		t.Errorf("after Ack: got %+v, want nil", d2)
	}
}

// TestQueueClient_EndToEnd_Nack_Redelivery proves a nacked message is
// available for re-consume with the expected DeliveryCount increment,
// exercised end-to-end through the SDK → inproc → Manager path.
func TestQueueClient_EndToEnd_Nack_Redelivery(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	qc, err := sdk.NewQueueClient(b.Transport(), "retries", "c")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "retries"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := qc.Publish(ctx, proto.Record{Value: []byte("retry-me")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act — consume, nack, re-consume.
	d1, err := qc.Consume(ctx)
	if err != nil || d1 == nil {
		t.Fatalf("Consume 1: d=%v err=%v", d1, err)
	}
	if err := qc.Nack(ctx, d1.ID); err != nil {
		t.Fatalf("Nack: %v", err)
	}
	d2, err := qc.Consume(ctx)
	if err != nil || d2 == nil {
		t.Fatalf("Consume 2: d=%v err=%v", d2, err)
	}

	// Assert — same body, count incremented.
	if got, want := string(d2.Record.Value), "retry-me"; got != want {
		t.Errorf("Record.Value: got %q, want %q", got, want)
	}
	if got, want := d2.DeliveryCount, int32(2); got != want {
		t.Errorf("DeliveryCount: got %d, want %d", got, want)
	}
}

// TestQueueClient_EndToEnd_DLQRouting covers the slice-3 DLQ semantic
// via the SDK client — a cap-exceeding delivery lands on the configured
// DLQ, visible from a second QueueClient bound to the DLQ.
func TestQueueClient_EndToEnd_DLQRouting(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	adminT := b.Transport()
	if _, ok := adminT.(sdk.QueueTransport); !ok {
		t.Fatal("transport does not implement sdk.QueueTransport")
	}
	srcClient, err := sdk.NewQueueClient(adminT, "src", "c")
	if err != nil {
		t.Fatalf("NewQueueClient src: %v", err)
	}
	dlqClient, err := sdk.NewQueueClient(adminT, "src.dlq", "dlq-reader")
	if err != nil {
		t.Fatalf("NewQueueClient dlq: %v", err)
	}
	// DLQ must exist before src references it.
	if err := dlqClient.Create(ctx, sdk.QueueCreateOptions{Name: "src.dlq"}); err != nil {
		t.Fatalf("Create dlq: %v", err)
	}
	if err := srcClient.Create(ctx, sdk.QueueCreateOptions{
		Name:             "src",
		MaxDeliveryCount: 1,
		DeadLetterQueue:  "src.dlq",
	}); err != nil {
		t.Fatalf("Create src: %v", err)
	}
	if err := srcClient.Publish(ctx, proto.Record{Value: []byte("poison")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act — first nack hits the cap and routes to DLQ.
	d, err := srcClient.Consume(ctx)
	if err != nil || d == nil {
		t.Fatalf("Consume src: d=%v err=%v", d, err)
	}
	if err := srcClient.Nack(ctx, d.ID); err != nil {
		t.Fatalf("Nack: %v", err)
	}

	// Assert — DLQ sees the poison record; src is empty.
	srcEmpty, err := srcClient.Consume(ctx)
	if err != nil {
		t.Fatalf("Consume src after DLQ: %v", err)
	}
	if srcEmpty != nil {
		t.Errorf("src after DLQ-route: got %+v, want nil", srcEmpty)
	}
	dlqMsg, err := dlqClient.Consume(ctx)
	if err != nil || dlqMsg == nil {
		t.Fatalf("Consume dlq: d=%v err=%v", dlqMsg, err)
	}
	if got, want := string(dlqMsg.Record.Value), "poison"; got != want {
		t.Errorf("DLQ record.Value: got %q, want %q", got, want)
	}
}

// TestQueueClient_EndToEnd_VisibilityTimeout exercises the slice-2
// visibility-timeout path end-to-end. Uses a short real-time wait so
// the test runs in deterministic sub-second time.
func TestQueueClient_EndToEnd_VisibilityTimeout(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	qc, err := sdk.NewQueueClient(b.Transport(), "vt", "c")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{
		Name:              "vt",
		VisibilityTimeout: 200 * time.Millisecond,
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := qc.Publish(ctx, proto.Record{Value: []byte("timeout-me")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d1, err := qc.Consume(ctx)
	if err != nil || d1 == nil {
		t.Fatalf("Consume 1: d=%v err=%v", d1, err)
	}

	// Act — wait past the deadline + trigger a Sweep via a second
	// Consume (no-op) then re-consume. In production Serve drives
	// Sweep; here we invoke it directly via a short wait + poll.
	time.Sleep(250 * time.Millisecond)
	b.SweepQueues()
	d2, err := qc.Consume(ctx)
	if err != nil {
		t.Fatalf("Consume 2: %v", err)
	}

	// Assert — same record, count=2 (first attempt + redelivery).
	if d2 == nil {
		t.Fatal("after timeout: got nil, want redelivery")
	}
	if got, want := d2.DeliveryCount, int32(2); got != want {
		t.Errorf("DeliveryCount: got %d, want %d", got, want)
	}
}

// TestQueueClient_IdempotentCreate confirms the ErrQueueExists sentinel
// flows through the SDK + wire path intact.
func TestQueueClient_IdempotentCreate(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	qc, err := sdk.NewQueueClient(b.Transport(), "dup", "c")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "dup"}); err != nil {
		t.Fatalf("Create 1: %v", err)
	}

	// Act
	err = qc.Create(ctx, sdk.QueueCreateOptions{Name: "dup"})

	// Assert
	if !errors.Is(err, sdk.ErrQueueExists) {
		t.Errorf("Create 2: got %v, want wrapping ErrQueueExists", err)
	}
}
