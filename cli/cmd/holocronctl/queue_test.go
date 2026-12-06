package main

import (
	"context"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// TestCLI_QueueCreatePublishConsume drives the three slice-7
// subcommands end-to-end against an embed.Broker. The CLI is the
// outermost contract — a regression here means an operator script
// visibly breaks.
func TestCLI_QueueCreatePublishConsume(t *testing.T) {
	// Arrange — embed broker listening on a free port.
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	// Act — create the queue.
	if err := run([]string{
		"queue", "create",
		"--addr", addr,
		"--name", "orders",
	}); err != nil {
		t.Fatalf("queue create: %v", err)
	}

	// Act — publish a record.
	if err := run([]string{
		"queue", "publish",
		"--addr", addr,
		"--name", "orders",
		"--value", "hello",
	}); err != nil {
		t.Fatalf("queue publish: %v", err)
	}

	// Act — consume + ack it.
	if err := run([]string{
		"queue", "consume",
		"--addr", addr,
		"--name", "orders",
	}); err != nil {
		t.Fatalf("queue consume: %v", err)
	}

	// Assert — consuming again finds nothing.
	tr, err := holocronnet.Dial(addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer tr.Close()
	qc, err := sdk.NewQueueClient(tr, "orders", "verifier")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	d, err := qc.Consume(ctx)
	if err != nil {
		t.Fatalf("post-consume check: %v", err)
	}
	if d != nil {
		t.Errorf("queue should be empty after ack; got %+v", d)
	}
}

// TestCLI_QueueCreate_Idempotent exercises the "queue already exists"
// path — holocronctl must exit zero so scripts calling create as
// ensure-exists continue to work.
func TestCLI_QueueCreate_Idempotent(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	// Act — create twice.
	for i := 0; i < 2; i++ {
		if err := run([]string{
			"queue", "create",
			"--addr", addr,
			"--name", "dup",
		}); err != nil {
			t.Fatalf("create iteration %d: %v", i, err)
		}
	}
}

// TestCLI_QueueConsume_Nack verifies the --nack flag keeps the
// message on the queue and increments the delivery count on the
// next consume.
func TestCLI_QueueConsume_Nack(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"queue", "create", "--addr", addr, "--name", "retries"}); err != nil {
		t.Fatalf("queue create: %v", err)
	}
	if err := run([]string{"queue", "publish", "--addr", addr, "--name", "retries", "--value", "x"}); err != nil {
		t.Fatalf("queue publish: %v", err)
	}

	// Act — consume with --nack.
	if err := run([]string{"queue", "consume", "--addr", addr, "--name", "retries", "--nack"}); err != nil {
		t.Fatalf("queue consume --nack: %v", err)
	}

	// Assert — the record is still there with DeliveryCount=2.
	tr, err := holocronnet.Dial(addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer tr.Close()
	qc, err := sdk.NewQueueClient(tr, "retries", "check")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	d, err := qc.Consume(ctx)
	if err != nil || d == nil {
		t.Fatalf("Consume after nack: d=%v err=%v", d, err)
	}
	if got, want := d.DeliveryCount, int32(2); got != want {
		t.Errorf("DeliveryCount after --nack: got %d, want %d", got, want)
	}
	if got, want := string(d.Record.Value), "x"; got != want {
		t.Errorf("Record.Value: got %q, want %q", got, want)
	}
}

// TestCLI_QueueConsume_EmptyQueueIsNotAnError — CLI gracefully
// handles the empty-queue path (prints a message or JSON noting
// empty, exits zero).
func TestCLI_QueueConsume_EmptyQueueIsNotAnError(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"queue", "create", "--addr", addr, "--name", "empty"}); err != nil {
		t.Fatalf("queue create: %v", err)
	}

	// Act — consume from empty queue.
	err = run([]string{"queue", "consume", "--addr", addr, "--name", "empty"})

	// Assert — zero exit, no error raised.
	if err != nil {
		t.Errorf("consume on empty queue: got %v, want nil (empty is not an error)", err)
	}
}

// _ silences the unused-import check on proto when only proto.Record
// types are referenced in another file of the package.
var _ = proto.Record{}
