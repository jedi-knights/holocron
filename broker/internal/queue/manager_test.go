package queue_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/jedi-knights/holocron/broker/internal/queue"
	"github.com/jedi-knights/holocron/proto"
)

// TestManager_PublishConsumeAck_RemovesMessage is the slice-1 acceptance
// test: a message that is published, consumed, and acked does not
// re-appear on a subsequent Consume. This is the smallest end-to-end
// behavior that proves the queue overlay works at all.
func TestManager_PublishConsumeAck_RemovesMessage(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	// Act
	if err := m.Publish(ctx, "orders", proto.Record{Value: []byte("hello")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d, err := m.Consume(ctx, "orders", "consumer-1")
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if d == nil {
		t.Fatal("Consume returned nil delivery, want message")
	}
	if got, want := string(d.Record.Value), "hello"; got != want {
		t.Errorf("Record.Value: got %q, want %q", got, want)
	}
	if got, want := d.DeliveryCount, int32(1); got != want {
		t.Errorf("DeliveryCount: got %d, want %d", got, want)
	}
	if err := m.Ack(ctx, d.ID); err != nil {
		t.Fatalf("Ack: %v", err)
	}

	// Assert — a second Consume returns nil (queue empty after ack).
	d2, err := m.Consume(ctx, "orders", "consumer-1")
	if err != nil {
		t.Fatalf("Consume (after Ack): %v", err)
	}
	if d2 != nil {
		t.Errorf("Consume after Ack: got delivery %+v, want nil", d2)
	}
}

// TestManager_Consume_EmptyQueue_ReturnsNil covers the "nothing to
// deliver" path — distinct from the queue-not-found error path.
func TestManager_Consume_EmptyQueue_ReturnsNil(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("q"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	// Act
	d, err := m.Consume(ctx, "q", "c")

	// Assert
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if d != nil {
		t.Errorf("empty queue: got %+v, want nil", d)
	}
}

// TestManager_Nack_RedeliversMessage proves a nacked message is
// available for re-consumption, and DeliveryCount increments.
func TestManager_Nack_RedeliversMessage(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("retries"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "retries", proto.Record{Value: []byte("retry-me")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act — consume, nack, re-consume.
	d1, err := m.Consume(ctx, "retries", "c")
	if err != nil || d1 == nil {
		t.Fatalf("Consume 1: d=%v err=%v", d1, err)
	}
	if err := m.Nack(ctx, d1.ID); err != nil {
		t.Fatalf("Nack: %v", err)
	}
	d2, err := m.Consume(ctx, "retries", "c")
	if err != nil {
		t.Fatalf("Consume 2: %v", err)
	}

	// Assert — same message body, DeliveryCount = 2.
	if d2 == nil {
		t.Fatal("Consume after Nack: got nil, want redelivery")
	}
	if got, want := string(d2.Record.Value), "retry-me"; got != want {
		t.Errorf("Record.Value: got %q, want %q", got, want)
	}
	if got, want := d2.DeliveryCount, int32(2); got != want {
		t.Errorf("DeliveryCount: got %d, want %d", got, want)
	}
}

// TestManager_FIFO_OrderPreserved verifies first-attempt delivery
// preserves publish order within a single queue — property 9 from
// docs/multimodel/testing-strategy.md.
func TestManager_FIFO_OrderPreserved(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("fifo"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	for i := 0; i < 10; i++ {
		if err := m.Publish(ctx, "fifo", proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}

	// Act + Assert — consume ten times, expect values 0..9 in order.
	for i := 0; i < 10; i++ {
		d, err := m.Consume(ctx, "fifo", "c")
		if err != nil || d == nil {
			t.Fatalf("Consume %d: d=%v err=%v", i, d, err)
		}
		if got, want := d.Record.Value[0], byte(i); got != want {
			t.Errorf("position %d: got %d, want %d", i, got, want)
		}
		if err := m.Ack(ctx, d.ID); err != nil {
			t.Fatalf("Ack %d: %v", i, err)
		}
	}
}

// TestManager_CreateQueue_Duplicate_ReturnsErrQueueExists ensures the
// error contract is stable for callers that treat duplicate-create as
// idempotent-via-check.
func TestManager_CreateQueue_Duplicate_ReturnsErrQueueExists(t *testing.T) {
	// Arrange
	m := queue.NewManager()

	// Act
	if err := m.CreateQueue("dup"); err != nil {
		t.Fatalf("first CreateQueue: %v", err)
	}
	err := m.CreateQueue("dup")

	// Assert
	if !errors.Is(err, queue.ErrQueueExists) {
		t.Errorf("got %v, want wrapping ErrQueueExists", err)
	}
}

// TestManager_CreateQueue_InvalidName rejects empty and reserved-prefix
// names per ADR-0006.
func TestManager_CreateQueue_InvalidName(t *testing.T) {
	// Arrange
	m := queue.NewManager()

	// Act + Assert — table-driven.
	for _, name := range []string{"", "_holocron.secret", "$holocron/foo"} {
		err := m.CreateQueue(name)
		if !errors.Is(err, queue.ErrInvalidQueueName) {
			t.Errorf("name %q: got %v, want wrapping ErrInvalidQueueName", name, err)
		}
	}
}

// TestManager_Publish_UnknownQueue_ReturnsErrQueueNotFound ensures
// publish to a never-created queue surfaces the error rather than
// auto-creating. Auto-create may become a configurable option later
// but is NOT the default.
func TestManager_Publish_UnknownQueue_ReturnsErrQueueNotFound(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()

	// Act
	err := m.Publish(ctx, "nope", proto.Record{Value: []byte("x")})

	// Assert
	if !errors.Is(err, queue.ErrQueueNotFound) {
		t.Errorf("got %v, want wrapping ErrQueueNotFound", err)
	}
}

// TestManager_ConcurrentPublishConsume covers the thread-safety claim on
// Manager. 50 publishers + 50 consumers racing on one queue should not
// lose or duplicate messages. Runs under -race in CI.
func TestManager_ConcurrentPublishConsume(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("race"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	const n = 500
	produced := make(chan int, n)
	consumed := make(chan int, n)

	// Act — fan out publishers, then fan out consumers.
	var pw sync.WaitGroup
	for i := 0; i < n; i++ {
		pw.Add(1)
		go func(v int) {
			defer pw.Done()
			if err := m.Publish(ctx, "race", proto.Record{Value: []byte{byte(v), byte(v >> 8)}}); err != nil {
				t.Errorf("Publish %d: %v", v, err)
				return
			}
			produced <- v
		}(i)
	}
	pw.Wait()
	close(produced)

	var cw sync.WaitGroup
	for i := 0; i < 8; i++ {
		cw.Add(1)
		go func(cid int) {
			defer cw.Done()
			for {
				d, err := m.Consume(ctx, "race", fmt.Sprintf("c-%d", cid))
				if err != nil {
					t.Errorf("Consume: %v", err)
					return
				}
				if d == nil {
					return // queue drained
				}
				v := int(d.Record.Value[0]) | int(d.Record.Value[1])<<8
				if err := m.Ack(ctx, d.ID); err != nil {
					t.Errorf("Ack: %v", err)
					return
				}
				consumed <- v
			}
		}(i)
	}
	cw.Wait()
	close(consumed)

	// Assert — every produced value shows up exactly once in consumed,
	// no duplicates, no loss.
	seen := make(map[int]int)
	for v := range consumed {
		seen[v]++
	}
	if len(seen) != n {
		t.Errorf("distinct values consumed: got %d, want %d", len(seen), n)
	}
	for v, count := range seen {
		if count != 1 {
			t.Errorf("value %d consumed %d times, want 1", v, count)
		}
	}
}

// TestManager_Ack_UnknownDelivery_ReturnsErrDeliveryNotFound covers the
// idempotent-ack path: a second Ack on the same DeliveryID should
// surface this error, not silently succeed.
func TestManager_Ack_UnknownDelivery_ReturnsErrDeliveryNotFound(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("q"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "q", proto.Record{Value: []byte("x")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d, err := m.Consume(ctx, "q", "c")
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}
	if err := m.Ack(ctx, d.ID); err != nil {
		t.Fatalf("first Ack: %v", err)
	}

	// Act — second Ack on the same ID.
	err = m.Ack(ctx, d.ID)

	// Assert
	if !errors.Is(err, queue.ErrDeliveryNotFound) {
		t.Errorf("got %v, want wrapping ErrDeliveryNotFound", err)
	}
}
