package queue_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/queue"
	"github.com/jedi-knights/holocron/proto"
)

// fakeClock is a monotonic clock injected via queue.WithClock so
// visibility-timeout tests can observe expiry deterministically
// without sleeping. Thread-safe — Advance races with Now() reads
// from the Manager's sweep goroutines (if any).
type fakeClock struct {
	nanos atomic.Int64
}

func newFakeClock(start time.Time) *fakeClock {
	c := &fakeClock{}
	c.nanos.Store(start.UnixNano())
	return c
}

func (c *fakeClock) Now() time.Time          { return time.Unix(0, c.nanos.Load()) }
func (c *fakeClock) Advance(d time.Duration) { c.nanos.Add(int64(d)) }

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

// TestManager_Consume_SetsDeadlineWhenVisibilityConfigured verifies a
// queue created with WithVisibilityTimeout stamps DeadlineAt on each
// delivery, computed from the Manager's injected clock + the configured
// timeout. Covers the "consume stamps a deadline" half of slice 2.
func TestManager_Consume_SetsDeadlineWhenVisibilityConfigured(t *testing.T) {
	// Arrange
	ctx := context.Background()
	start := time.Unix(1_700_000_000, 0)
	clock := newFakeClock(start)
	m := queue.NewManager(queue.WithClock(clock.Now))
	if err := m.CreateQueue("vt", queue.WithVisibilityTimeout(30*time.Second)); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "vt", proto.Record{Value: []byte("x")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act
	d, err := m.Consume(ctx, "vt", "c")

	// Assert
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}
	want := start.Add(30 * time.Second)
	if !d.DeadlineAt.Equal(want) {
		t.Errorf("DeadlineAt: got %v, want %v", d.DeadlineAt, want)
	}
}

// TestManager_Consume_NoDeadlineWithoutVisibilityTimeout confirms the
// zero-value DeadlineAt semantic — queues without a visibility timeout
// don't participate in Sweep-driven redelivery.
func TestManager_Consume_NoDeadlineWithoutVisibilityTimeout(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager(queue.WithClock(newFakeClock(time.Unix(1_700_000_000, 0)).Now))
	if err := m.CreateQueue("plain"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "plain", proto.Record{Value: []byte("x")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act
	d, err := m.Consume(ctx, "plain", "c")

	// Assert
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}
	if !d.DeadlineAt.IsZero() {
		t.Errorf("DeadlineAt: got %v, want zero value", d.DeadlineAt)
	}
}

// TestManager_Sweep_RedeliversExpiredInflight proves the core slice-2
// invariant: a delivery whose DeadlineAt has passed becomes available
// for redelivery on the next Consume, with DeliveryCount+1. Property 7
// (visibility) + Property 8 (redelivery bound) partial coverage from
// docs/multimodel/testing-strategy.md.
func TestManager_Sweep_RedeliversExpiredInflight(t *testing.T) {
	// Arrange
	ctx := context.Background()
	clock := newFakeClock(time.Unix(1_700_000_000, 0))
	m := queue.NewManager(queue.WithClock(clock.Now))
	if err := m.CreateQueue("vt", queue.WithVisibilityTimeout(30*time.Second)); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "vt", proto.Record{Value: []byte("retry-me")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d1, err := m.Consume(ctx, "vt", "c")
	if err != nil || d1 == nil {
		t.Fatalf("Consume 1: d=%v err=%v", d1, err)
	}
	if got, want := d1.DeliveryCount, int32(1); got != want {
		t.Fatalf("Consume 1 DeliveryCount: got %d, want %d", got, want)
	}

	// Act — advance past the deadline, Sweep, re-Consume.
	clock.Advance(31 * time.Second)
	reclaimed := m.Sweep()
	d2, err := m.Consume(ctx, "vt", "c")

	// Assert
	if reclaimed != 1 {
		t.Errorf("Sweep: reclaimed=%d, want 1", reclaimed)
	}
	if err != nil || d2 == nil {
		t.Fatalf("Consume 2: d=%v err=%v", d2, err)
	}
	if got, want := string(d2.Record.Value), "retry-me"; got != want {
		t.Errorf("Record.Value: got %q, want %q", got, want)
	}
	if got, want := d2.DeliveryCount, int32(2); got != want {
		t.Errorf("DeliveryCount: got %d, want %d", got, want)
	}
	// And the first delivery's ID is now gone from inflight — a late
	// Ack must surface ErrDeliveryNotFound rather than silently
	// completing the wrong delivery.
	if err := m.Ack(ctx, d1.ID); !errors.Is(err, queue.ErrDeliveryNotFound) {
		t.Errorf("late Ack of reclaimed delivery: got %v, want wrapping ErrDeliveryNotFound", err)
	}
}

// TestManager_Sweep_IgnoresNotYetExpired is the symmetric check: if the
// clock has not passed DeadlineAt, Sweep must be a no-op and the
// delivery stays in flight.
func TestManager_Sweep_IgnoresNotYetExpired(t *testing.T) {
	// Arrange
	ctx := context.Background()
	clock := newFakeClock(time.Unix(1_700_000_000, 0))
	m := queue.NewManager(queue.WithClock(clock.Now))
	if err := m.CreateQueue("vt", queue.WithVisibilityTimeout(30*time.Second)); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "vt", proto.Record{Value: []byte("x")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d, err := m.Consume(ctx, "vt", "c")
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}

	// Act — advance a short time, within the timeout window.
	clock.Advance(5 * time.Second)
	reclaimed := m.Sweep()

	// Assert — nothing reclaimed; the original delivery is still in
	// flight and Ack succeeds.
	if reclaimed != 0 {
		t.Errorf("Sweep: reclaimed=%d, want 0", reclaimed)
	}
	if err := m.Ack(ctx, d.ID); err != nil {
		t.Errorf("Ack within timeout window: %v", err)
	}
}

// TestManager_Sweep_AckBeforeTimeout_NoRedelivery proves Property 7's
// safety side: between Consume and Ack, no other consumer sees the
// in-flight message. After Ack, subsequent Sweeps are no-ops because
// the delivery is no longer in the inflight table.
func TestManager_Sweep_AckBeforeTimeout_NoRedelivery(t *testing.T) {
	// Arrange
	ctx := context.Background()
	clock := newFakeClock(time.Unix(1_700_000_000, 0))
	m := queue.NewManager(queue.WithClock(clock.Now))
	if err := m.CreateQueue("vt", queue.WithVisibilityTimeout(30*time.Second)); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "vt", proto.Record{Value: []byte("done")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d, err := m.Consume(ctx, "vt", "c")
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}

	// Act — Ack within the timeout, then advance past the original deadline.
	if err := m.Ack(ctx, d.ID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	clock.Advance(60 * time.Second)
	reclaimed := m.Sweep()
	d2, err := m.Consume(ctx, "vt", "c")

	// Assert — nothing was reclaimed, and Consume finds nothing.
	if reclaimed != 0 {
		t.Errorf("Sweep after Ack: reclaimed=%d, want 0", reclaimed)
	}
	if err != nil {
		t.Fatalf("second Consume: %v", err)
	}
	if d2 != nil {
		t.Errorf("Consume after Ack: got %+v, want nil", d2)
	}
}

// TestManager_Sweep_MultipleExpired_ReclaimsAll verifies Sweep is
// not O(1) in effect — several expired deliveries all come back on a
// single Sweep call.
func TestManager_Sweep_MultipleExpired_ReclaimsAll(t *testing.T) {
	// Arrange
	ctx := context.Background()
	clock := newFakeClock(time.Unix(1_700_000_000, 0))
	m := queue.NewManager(queue.WithClock(clock.Now))
	if err := m.CreateQueue("vt", queue.WithVisibilityTimeout(30*time.Second)); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	const n = 5
	for i := 0; i < n; i++ {
		if err := m.Publish(ctx, "vt", proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	// Consume them all so they are inflight.
	ids := make([]queue.DeliveryID, 0, n)
	for i := 0; i < n; i++ {
		d, err := m.Consume(ctx, "vt", "c")
		if err != nil || d == nil {
			t.Fatalf("Consume %d: d=%v err=%v", i, d, err)
		}
		ids = append(ids, d.ID)
	}

	// Act
	clock.Advance(31 * time.Second)
	reclaimed := m.Sweep()

	// Assert — all five are back in pending.
	if reclaimed != n {
		t.Errorf("Sweep: reclaimed=%d, want %d", reclaimed, n)
	}
	for i := 0; i < n; i++ {
		d, err := m.Consume(ctx, "vt", "c")
		if err != nil || d == nil {
			t.Fatalf("re-Consume %d: d=%v err=%v", i, d, err)
		}
		if got, want := d.DeliveryCount, int32(2); got != want {
			t.Errorf("re-Consume %d DeliveryCount: got %d, want %d", i, got, want)
		}
	}
	// And every original ID is unknown now.
	for _, id := range ids {
		if err := m.Ack(ctx, id); !errors.Is(err, queue.ErrDeliveryNotFound) {
			t.Errorf("stale Ack of id=%d: got %v, want wrapping ErrDeliveryNotFound", id, err)
		}
	}
}

// TestManager_Serve_SweepsPeriodically starts Serve on a background
// goroutine and verifies it reclaims an expired delivery without the
// test having to call Sweep itself. Uses a small real-time interval
// since Serve ticks against the wall clock; the fake clock still
// drives DeadlineAt vs. Sweep's `now` comparison.
func TestManager_Serve_SweepsPeriodically(t *testing.T) {
	// Arrange
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := newFakeClock(time.Unix(1_700_000_000, 0))
	m := queue.NewManager(queue.WithClock(clock.Now))
	if err := m.CreateQueue("vt", queue.WithVisibilityTimeout(30*time.Second)); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "vt", proto.Record{Value: []byte("async")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d, err := m.Consume(ctx, "vt", "c")
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}

	// Act — launch Serve with a short real interval, advance the fake
	// clock past the deadline, and poll for Serve to reclaim it.
	done := make(chan struct{})
	go func() {
		m.Serve(ctx, 5*time.Millisecond)
		close(done)
	}()
	clock.Advance(31 * time.Second)

	// Assert — a re-Consume within a bounded wait finds the redelivered
	// message. The deadline is generous (1 s) so a slow CI runner does
	// not false-fail.
	deadline := time.Now().Add(1 * time.Second)
	var d2 *queue.Delivery
	for time.Now().Before(deadline) {
		d2, err = m.Consume(ctx, "vt", "c")
		if err != nil {
			t.Fatalf("re-Consume: %v", err)
		}
		if d2 != nil {
			break
		}
		time.Sleep(1 * time.Millisecond)
	}
	cancel()
	<-done
	if d2 == nil {
		t.Fatal("Serve did not reclaim expired delivery within 1s")
	}
	if got, want := d2.DeliveryCount, int32(2); got != want {
		t.Errorf("DeliveryCount: got %d, want %d", got, want)
	}
}

// TestManager_CreateQueue_WithMissingDLQ_Returns_ErrDeadLetterQueueNotFound
// enforces the "DLQ must exist first" contract: creating a source queue
// that references an unknown DLQ fails cleanly instead of leaving the
// source queue registered with a dangling target.
func TestManager_CreateQueue_WithMissingDLQ_Returns_ErrDeadLetterQueueNotFound(t *testing.T) {
	// Arrange
	m := queue.NewManager()

	// Act
	err := m.CreateQueue("src",
		queue.WithMaxDeliveryCount(3),
		queue.WithDeadLetterQueue("does-not-exist"),
	)

	// Assert
	if !errors.Is(err, queue.ErrDeadLetterQueueNotFound) {
		t.Fatalf("got %v, want wrapping ErrDeadLetterQueueNotFound", err)
	}
	// And the source queue is NOT registered — a Publish must fail
	// with ErrQueueNotFound rather than silently succeeding.
	if err := m.Publish(context.Background(), "src", proto.Record{}); !errors.Is(err, queue.ErrQueueNotFound) {
		t.Errorf("Publish on half-created queue: got %v, want wrapping ErrQueueNotFound", err)
	}
}

// TestManager_CreateQueue_WithNegativeMaxDeliveryCount_ReturnsError validates
// the positive-only contract on WithMaxDeliveryCount. Zero is legal (= no
// cap); negative is a programmer error that should fail loudly rather
// than silently round to zero.
func TestManager_CreateQueue_WithNegativeMaxDeliveryCount_ReturnsError(t *testing.T) {
	// Arrange
	m := queue.NewManager()

	// Act
	err := m.CreateQueue("q", queue.WithMaxDeliveryCount(-1))

	// Assert
	if !errors.Is(err, queue.ErrInvalidMaxDeliveryCount) {
		t.Errorf("got %v, want wrapping ErrInvalidMaxDeliveryCount", err)
	}
}

// TestManager_Nack_AtMaxDeliveryCount_RoutesToDeadLetter is the core
// slice-3 Nack-path invariant: a message at the delivery cap goes to
// the configured DLQ on Nack rather than being requeued on the source.
// Property 8 from docs/multimodel/testing-strategy.md.
func TestManager_Nack_AtMaxDeliveryCount_RoutesToDeadLetter(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("src.dlq"); err != nil {
		t.Fatalf("CreateQueue dlq: %v", err)
	}
	if err := m.CreateQueue("src",
		queue.WithMaxDeliveryCount(2),
		queue.WithDeadLetterQueue("src.dlq"),
	); err != nil {
		t.Fatalf("CreateQueue src: %v", err)
	}
	if err := m.Publish(ctx, "src", proto.Record{Value: []byte("poison")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act — consume + nack twice (deliveries 1 and 2). The second
	// nack is at the cap, so it must route to DLQ instead of requeue.
	for i := 1; i <= 2; i++ {
		d, err := m.Consume(ctx, "src", "c")
		if err != nil || d == nil {
			t.Fatalf("Consume %d: d=%v err=%v", i, d, err)
		}
		if got, want := d.DeliveryCount, int32(i); got != want {
			t.Errorf("Consume %d DeliveryCount: got %d, want %d", i, got, want)
		}
		if err := m.Nack(ctx, d.ID); err != nil {
			t.Fatalf("Nack %d: %v", i, err)
		}
	}

	// Assert — src is empty, DLQ has the record.
	srcNext, err := m.Consume(ctx, "src", "c")
	if err != nil {
		t.Fatalf("Consume src post-DLQ: %v", err)
	}
	if srcNext != nil {
		t.Errorf("src after DLQ-routing: got %+v, want nil", srcNext)
	}
	dlqMsg, err := m.Consume(ctx, "src.dlq", "dlq-reader")
	if err != nil || dlqMsg == nil {
		t.Fatalf("Consume dlq: d=%v err=%v", dlqMsg, err)
	}
	if got, want := string(dlqMsg.Record.Value), "poison"; got != want {
		t.Errorf("DLQ record.Value: got %q, want %q", got, want)
	}
}

// TestManager_Nack_BelowMaxDeliveryCount_Requeues verifies the other
// side of the branch: a nack below the cap requeues on the source as
// before, DLQ untouched.
func TestManager_Nack_BelowMaxDeliveryCount_Requeues(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("src.dlq"); err != nil {
		t.Fatalf("CreateQueue dlq: %v", err)
	}
	if err := m.CreateQueue("src",
		queue.WithMaxDeliveryCount(3),
		queue.WithDeadLetterQueue("src.dlq"),
	); err != nil {
		t.Fatalf("CreateQueue src: %v", err)
	}
	if err := m.Publish(ctx, "src", proto.Record{Value: []byte("retry")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act — consume + nack once (delivery 1, below cap of 3).
	d1, err := m.Consume(ctx, "src", "c")
	if err != nil || d1 == nil {
		t.Fatalf("Consume 1: d=%v err=%v", d1, err)
	}
	if err := m.Nack(ctx, d1.ID); err != nil {
		t.Fatalf("Nack 1: %v", err)
	}

	// Assert — src still has the record (as DeliveryCount=2), DLQ empty.
	d2, err := m.Consume(ctx, "src", "c")
	if err != nil || d2 == nil {
		t.Fatalf("Consume 2: d=%v err=%v", d2, err)
	}
	if got, want := d2.DeliveryCount, int32(2); got != want {
		t.Errorf("DeliveryCount: got %d, want %d", got, want)
	}
	dlqMsg, err := m.Consume(ctx, "src.dlq", "dlq-reader")
	if err != nil {
		t.Fatalf("Consume dlq: %v", err)
	}
	if dlqMsg != nil {
		t.Errorf("DLQ before cap: got %+v, want nil", dlqMsg)
	}
}

// TestManager_Sweep_AtMaxDeliveryCount_RoutesToDeadLetter mirrors the
// Nack test for the visibility-timeout path: a reclaimed delivery at
// the cap goes to DLQ, not back to the source.
func TestManager_Sweep_AtMaxDeliveryCount_RoutesToDeadLetter(t *testing.T) {
	// Arrange
	ctx := context.Background()
	clock := newFakeClock(time.Unix(1_700_000_000, 0))
	m := queue.NewManager(queue.WithClock(clock.Now))
	if err := m.CreateQueue("src.dlq"); err != nil {
		t.Fatalf("CreateQueue dlq: %v", err)
	}
	if err := m.CreateQueue("src",
		queue.WithVisibilityTimeout(10*time.Second),
		queue.WithMaxDeliveryCount(2),
		queue.WithDeadLetterQueue("src.dlq"),
	); err != nil {
		t.Fatalf("CreateQueue src: %v", err)
	}
	if err := m.Publish(ctx, "src", proto.Record{Value: []byte("slow-poison")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act — consume twice, letting each delivery time out via Sweep.
	for i := 1; i <= 2; i++ {
		d, err := m.Consume(ctx, "src", "c")
		if err != nil || d == nil {
			t.Fatalf("Consume %d: d=%v err=%v", i, d, err)
		}
		if got, want := d.DeliveryCount, int32(i); got != want {
			t.Errorf("Consume %d DeliveryCount: got %d, want %d", i, got, want)
		}
		clock.Advance(11 * time.Second)
		reclaimed := m.Sweep()
		if reclaimed != 1 {
			t.Errorf("Sweep %d: reclaimed=%d, want 1", i, reclaimed)
		}
	}

	// Assert — src is empty (the second Sweep routed to DLQ), DLQ has the record.
	srcNext, err := m.Consume(ctx, "src", "c")
	if err != nil {
		t.Fatalf("Consume src post-DLQ: %v", err)
	}
	if srcNext != nil {
		t.Errorf("src after DLQ-routing: got %+v, want nil", srcNext)
	}
	dlqMsg, err := m.Consume(ctx, "src.dlq", "dlq-reader")
	if err != nil || dlqMsg == nil {
		t.Fatalf("Consume dlq: d=%v err=%v", dlqMsg, err)
	}
	if got, want := string(dlqMsg.Record.Value), "slow-poison"; got != want {
		t.Errorf("DLQ record.Value: got %q, want %q", got, want)
	}
}

// TestManager_Nack_WithMaxCountButNoDLQ_DropsAtCap verifies that a
// queue with a max delivery count but no DLQ configured drops messages
// at the cap rather than falling back to requeue-forever. Silently
// requeuing past the cap would defeat the cap entirely; dropping with
// no DLQ matches the "cap means stop redelivering" contract.
func TestManager_Nack_WithMaxCountButNoDLQ_DropsAtCap(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("src", queue.WithMaxDeliveryCount(2)); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "src", proto.Record{Value: []byte("drop-me")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act — nack twice to hit the cap.
	for i := 1; i <= 2; i++ {
		d, err := m.Consume(ctx, "src", "c")
		if err != nil || d == nil {
			t.Fatalf("Consume %d: d=%v err=%v", i, d, err)
		}
		if err := m.Nack(ctx, d.ID); err != nil {
			t.Fatalf("Nack %d: %v", i, err)
		}
	}

	// Assert — src is empty; no DLQ exists to receive.
	srcNext, err := m.Consume(ctx, "src", "c")
	if err != nil {
		t.Fatalf("Consume post-cap: %v", err)
	}
	if srcNext != nil {
		t.Errorf("src after cap-drop: got %+v, want nil", srcNext)
	}
}

// TestManager_SetCredit_ZeroBlocksConsume verifies the AMQP-style
// flow-control cap: with credit=0 for a (queue, consumer), Consume
// returns nil even when the queue has pending records.
func TestManager_SetCredit_ZeroBlocksConsume(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "orders", proto.Record{Value: []byte("a")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act
	if err := m.SetCredit("orders", "c1", 0); err != nil {
		t.Fatalf("SetCredit: %v", err)
	}
	d, err := m.Consume(ctx, "orders", "c1")

	// Assert
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if d != nil {
		t.Errorf("Consume at credit=0: got %+v, want nil", d)
	}
}

// TestManager_SetCredit_CapsInflight verifies that credit N permits
// at most N in-flight deliveries per (queue, consumer) — a third
// Consume when two deliveries are already inflight returns nil.
func TestManager_SetCredit_CapsInflight(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("q"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	for i := 0; i < 5; i++ {
		if err := m.Publish(ctx, "q", proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	if err := m.SetCredit("q", "worker", 2); err != nil {
		t.Fatalf("SetCredit: %v", err)
	}

	// Act — two consumes should succeed, the third is capped.
	d1, _ := m.Consume(ctx, "q", "worker")
	d2, _ := m.Consume(ctx, "q", "worker")
	d3, err := m.Consume(ctx, "q", "worker")

	// Assert
	if err != nil {
		t.Fatalf("Consume (3rd): %v", err)
	}
	if d1 == nil || d2 == nil {
		t.Fatalf("first two consumes: d1=%v d2=%v, want both non-nil", d1, d2)
	}
	if d3 != nil {
		t.Errorf("Consume at inflight cap: got %+v, want nil", d3)
	}
}

// TestManager_SetCredit_AckFreesCapacity verifies that Ack reduces
// the inflight count so capacity is restored — the next Consume
// after an Ack-at-cap succeeds.
func TestManager_SetCredit_AckFreesCapacity(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("q"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	for i := 0; i < 3; i++ {
		if err := m.Publish(ctx, "q", proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	if err := m.SetCredit("q", "worker", 1); err != nil {
		t.Fatalf("SetCredit: %v", err)
	}

	// Act
	d1, _ := m.Consume(ctx, "q", "worker")
	if d1 == nil {
		t.Fatal("first consume returned nil")
	}
	// At cap — second consume is nil.
	if d, _ := m.Consume(ctx, "q", "worker"); d != nil {
		t.Fatalf("Consume at cap: got %+v, want nil", d)
	}
	if err := m.Ack(ctx, d1.ID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	// Ack freed one unit of credit.
	d2, err := m.Consume(ctx, "q", "worker")

	// Assert
	if err != nil {
		t.Fatalf("Consume after Ack: %v", err)
	}
	if d2 == nil {
		t.Error("Consume after Ack: got nil, want next message")
	}
}

// TestManager_SetCredit_PerConsumerIsolation verifies that credit
// scopes by (queue, consumer): one consumer at cap does not block a
// different consumer on the same queue.
func TestManager_SetCredit_PerConsumerIsolation(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("q"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	for i := 0; i < 4; i++ {
		if err := m.Publish(ctx, "q", proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	if err := m.SetCredit("q", "a", 1); err != nil {
		t.Fatalf("SetCredit a: %v", err)
	}
	if err := m.SetCredit("q", "b", 1); err != nil {
		t.Fatalf("SetCredit b: %v", err)
	}

	// Act — each consumer gets exactly one (their cap).
	da1, _ := m.Consume(ctx, "q", "a")
	db1, _ := m.Consume(ctx, "q", "b")
	da2, _ := m.Consume(ctx, "q", "a")

	// Assert
	if da1 == nil || db1 == nil {
		t.Fatalf("first-round: a=%v b=%v, want both non-nil", da1, db1)
	}
	if da2 != nil {
		t.Errorf("a at cap: got %+v, want nil", da2)
	}
}

// TestManager_SetCredit_UnknownQueue returns ErrQueueNotFound so the
// wire layer can map it to a clear status rather than succeeding on
// a phantom queue.
func TestManager_SetCredit_UnknownQueue(t *testing.T) {
	// Arrange
	m := queue.NewManager()

	// Act
	err := m.SetCredit("nope", "c", 1)

	// Assert
	if !errors.Is(err, queue.ErrQueueNotFound) {
		t.Errorf("SetCredit on unknown queue: got %v, want ErrQueueNotFound", err)
	}
}

// TestManager_Consume_DefaultUnlimitedCredit verifies the backward-
// compatible default: a (queue, consumer) pair with no SetCredit call
// sees no cap — Consume returns messages until the queue is empty.
// Protects pre-slice-4 clients.
func TestManager_Consume_DefaultUnlimitedCredit(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("q"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	for i := 0; i < 50; i++ {
		if err := m.Publish(ctx, "q", proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}

	// Act — consume all 50 without ever calling SetCredit.
	got := 0
	for {
		d, err := m.Consume(ctx, "q", "worker")
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
		if d == nil {
			break
		}
		got++
	}

	// Assert
	if got != 50 {
		t.Errorf("Consume without SetCredit: got %d messages, want 50 (unbounded default)", got)
	}
}

// --- Per-message delivery delay (SQS DelaySeconds parity) ---

// TestManager_PublishWithDelay_NotVisibleBeforeDeadline proves a
// delayed message is withheld from Consume until its delay elapses.
// This is the core SQS DelaySeconds behavior.
func TestManager_PublishWithDelay_NotVisibleBeforeDeadline(t *testing.T) {
	// Arrange
	ctx := context.Background()
	clk := newFakeClock(time.Unix(1700000000, 0))
	m := queue.NewManager(queue.WithClock(clk.Now))
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	// Act
	if err := m.Publish(ctx, "orders", proto.Record{Value: []byte("later")}, queue.WithDelay(30*time.Second)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	clk.Advance(29 * time.Second)
	d, err := m.Consume(ctx, "orders", "c1")

	// Assert
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if d != nil {
		t.Errorf("Consume before delay elapsed: got delivery %+v, want nil", d)
	}
}

// TestManager_PublishWithDelay_VisibleAfterDelay proves the message
// becomes consumable once the clock passes its visibility instant,
// with a first-attempt DeliveryCount of 1 (the delay is not a
// delivery attempt).
func TestManager_PublishWithDelay_VisibleAfterDelay(t *testing.T) {
	// Arrange
	ctx := context.Background()
	clk := newFakeClock(time.Unix(1700000000, 0))
	m := queue.NewManager(queue.WithClock(clk.Now))
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "orders", proto.Record{Value: []byte("later")}, queue.WithDelay(30*time.Second)); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act
	clk.Advance(30 * time.Second)
	d, err := m.Consume(ctx, "orders", "c1")

	// Assert
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if d == nil {
		t.Fatal("Consume after delay elapsed: got nil, want delivery")
	}
	if got, want := string(d.Record.Value), "later"; got != want {
		t.Errorf("Record.Value: got %q, want %q", got, want)
	}
	if got, want := d.DeliveryCount, int32(1); got != want {
		t.Errorf("DeliveryCount: got %d, want %d", got, want)
	}
}

// TestManager_PublishWithDelay_DoesNotBlockUndelayedMessages is the
// head-of-line guard: a delayed message published FIRST must not
// stall an immediate message published after it. Regression anchor —
// keeping delayed records out of the pending FIFO is the whole point
// of the separate heap.
func TestManager_PublishWithDelay_DoesNotBlockUndelayedMessages(t *testing.T) {
	// Arrange
	ctx := context.Background()
	clk := newFakeClock(time.Unix(1700000000, 0))
	m := queue.NewManager(queue.WithClock(clk.Now))
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	// Act
	if err := m.Publish(ctx, "orders", proto.Record{Value: []byte("delayed")}, queue.WithDelay(time.Hour)); err != nil {
		t.Fatalf("Publish (delayed): %v", err)
	}
	if err := m.Publish(ctx, "orders", proto.Record{Value: []byte("immediate")}); err != nil {
		t.Fatalf("Publish (immediate): %v", err)
	}
	d, err := m.Consume(ctx, "orders", "c1")

	// Assert
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if d == nil {
		t.Fatal("Consume: got nil, want the immediate message")
	}
	if got, want := string(d.Record.Value), "immediate"; got != want {
		t.Errorf("Record.Value: got %q, want %q — delayed message head-of-line blocked the queue", got, want)
	}
}

// TestManager_PublishWithDelay_EarliestDeadlineFirst proves delayed
// messages are promoted in visibility order, not publish order: a
// short delay published second becomes available before a long delay
// published first.
func TestManager_PublishWithDelay_EarliestDeadlineFirst(t *testing.T) {
	// Arrange
	ctx := context.Background()
	clk := newFakeClock(time.Unix(1700000000, 0))
	m := queue.NewManager(queue.WithClock(clk.Now))
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "orders", proto.Record{Value: []byte("long")}, queue.WithDelay(10*time.Minute)); err != nil {
		t.Fatalf("Publish (long): %v", err)
	}
	if err := m.Publish(ctx, "orders", proto.Record{Value: []byte("short")}, queue.WithDelay(time.Minute)); err != nil {
		t.Fatalf("Publish (short): %v", err)
	}

	// Act
	clk.Advance(2 * time.Minute)
	first, err := m.Consume(ctx, "orders", "c1")
	if err != nil {
		t.Fatalf("Consume (first): %v", err)
	}
	clk.Advance(10 * time.Minute)
	second, err := m.Consume(ctx, "orders", "c1")
	if err != nil {
		t.Fatalf("Consume (second): %v", err)
	}

	// Assert
	if first == nil || second == nil {
		t.Fatalf("want two deliveries, got first=%v second=%v", first, second)
	}
	if got, want := string(first.Record.Value), "short"; got != want {
		t.Errorf("first delivery: got %q, want %q", got, want)
	}
	if got, want := string(second.Record.Value), "long"; got != want {
		t.Errorf("second delivery: got %q, want %q", got, want)
	}
}

// TestManager_PublishWithDelay_ZeroIsImmediate pins WithDelay(0) to
// the undelayed path so callers can pass a computed duration without
// branching.
func TestManager_PublishWithDelay_ZeroIsImmediate(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	// Act
	if err := m.Publish(ctx, "orders", proto.Record{Value: []byte("now")}, queue.WithDelay(0)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d, err := m.Consume(ctx, "orders", "c1")

	// Assert
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if d == nil {
		t.Fatal("Consume: got nil, want the message (zero delay must be immediate)")
	}
}

// TestManager_PublishWithDelay_NegativeRejected proves a negative
// delay is a caller error rather than being silently clamped — a
// clamp would hide a unit-conversion bug at the call site.
func TestManager_PublishWithDelay_NegativeRejected(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	// Act
	err := m.Publish(ctx, "orders", proto.Record{Value: []byte("bad")}, queue.WithDelay(-time.Second))

	// Assert
	if !errors.Is(err, queue.ErrInvalidDelay) {
		t.Errorf("Publish with negative delay: got %v, want ErrInvalidDelay", err)
	}
	d, cerr := m.Consume(ctx, "orders", "c1")
	if cerr != nil {
		t.Fatalf("Consume: %v", cerr)
	}
	if d != nil {
		t.Errorf("rejected publish still enqueued a message: %+v", d)
	}
}

// TestManager_PublishWithDelay_ExceedsMaxRejected bounds the delay so
// a caller cannot park a record past any plausible retention window.
func TestManager_PublishWithDelay_ExceedsMaxRejected(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	// Act
	err := m.Publish(ctx, "orders", proto.Record{Value: []byte("bad")}, queue.WithDelay(queue.MaxDelay+time.Second))

	// Assert
	if !errors.Is(err, queue.ErrInvalidDelay) {
		t.Errorf("Publish with over-max delay: got %v, want ErrInvalidDelay", err)
	}
}

// --- Per-group delivery affinity (ordered competing consumers) ---

// pubGroup publishes value into the named queue tagged with a message
// group, failing the test on error.
func pubGroup(t *testing.T, m *queue.Manager, qname, group, value string) {
	t.Helper()
	err := m.Publish(context.Background(), qname,
		proto.Record{Value: []byte(value)}, queue.WithMessageGroup(group))
	if err != nil {
		t.Fatalf("Publish(group=%q, value=%q): %v", group, value, err)
	}
}

// indexOf returns the position of v in xs, or -1.
func indexOf(xs []string, v string) int {
	for i, x := range xs {
		if x == v {
			return i
		}
	}
	return -1
}

// TestManager_Group_OneInFlightPerGroup is the core affinity
// invariant: while a group has an unacked delivery, no other message
// of that group is handed out. This is what makes strict per-group
// ordering survive competing consumers.
func TestManager_Group_OneInFlightPerGroup(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	pubGroup(t, m, "orders", "cust-1", "a")
	pubGroup(t, m, "orders", "cust-1", "b")

	// Act
	first, err := m.Consume(ctx, "orders", "c1")
	if err != nil || first == nil {
		t.Fatalf("Consume(c1): d=%v err=%v", first, err)
	}
	second, err := m.Consume(ctx, "orders", "c2")

	// Assert
	if err != nil {
		t.Fatalf("Consume(c2): %v", err)
	}
	if second != nil {
		t.Errorf("second consumer got %q while group cust-1 had an in-flight delivery; want nil",
			second.Record.Value)
	}
	if got, want := string(first.Record.Value), "a"; got != want {
		t.Errorf("first delivery: got %q, want %q", got, want)
	}
}

// TestManager_Group_AckReleasesNextInGroup proves the group unblocks
// on ack and delivers the next message in publish order.
func TestManager_Group_AckReleasesNextInGroup(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	for _, v := range []string{"a", "b", "c"} {
		pubGroup(t, m, "orders", "cust-1", v)
	}

	// Act
	var got []string
	for range 3 {
		d, err := m.Consume(ctx, "orders", "c1")
		if err != nil || d == nil {
			t.Fatalf("Consume: d=%v err=%v", d, err)
		}
		got = append(got, string(d.Record.Value))
		if err := m.Ack(ctx, d.ID); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}

	// Assert
	want := []string{"a", "b", "c"}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("index %d: got %q, want %q (full: %v)", i, got[i], want[i], got)
		}
	}
}

// TestManager_Group_DistinctGroupsRunInParallel proves affinity is
// per-group, not a queue-wide lock: two consumers working different
// groups both make progress at once. This keeps an ordered queue
// throughput-scalable.
func TestManager_Group_DistinctGroupsRunInParallel(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	pubGroup(t, m, "orders", "cust-1", "one-a")
	pubGroup(t, m, "orders", "cust-2", "two-a")

	// Act
	first, err := m.Consume(ctx, "orders", "c1")
	if err != nil || first == nil {
		t.Fatalf("Consume(c1): d=%v err=%v", first, err)
	}
	second, err := m.Consume(ctx, "orders", "c2")

	// Assert
	if err != nil {
		t.Fatalf("Consume(c2): %v", err)
	}
	if second == nil {
		t.Fatal("second consumer got nil; distinct groups must deliver in parallel")
	}
	if first.MessageGroup == second.MessageGroup {
		t.Errorf("both deliveries came from group %q; want different groups", first.MessageGroup)
	}
}

// TestManager_Group_NackPreservesHeadPosition proves a nacked message
// returns to the HEAD of its own group, so a retry cannot be overtaken
// by a later message in the same group.
func TestManager_Group_NackPreservesHeadPosition(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	pubGroup(t, m, "orders", "cust-1", "a")
	pubGroup(t, m, "orders", "cust-1", "b")

	// Act
	d, err := m.Consume(ctx, "orders", "c1")
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}
	if err := m.Nack(ctx, d.ID); err != nil {
		t.Fatalf("Nack: %v", err)
	}
	again, err := m.Consume(ctx, "orders", "c1")

	// Assert
	if err != nil || again == nil {
		t.Fatalf("Consume (after nack): d=%v err=%v", again, err)
	}
	if got, want := string(again.Record.Value), "a"; got != want {
		t.Errorf("after nack: got %q, want %q — a later message in the group overtook the retry", got, want)
	}
	if got, want := again.DeliveryCount, int32(2); got != want {
		t.Errorf("DeliveryCount: got %d, want %d", got, want)
	}
}

// TestManager_Group_VisibilityTimeoutReleasesGroup proves a consumer
// that dies without acking does not block its group forever.
func TestManager_Group_VisibilityTimeoutReleasesGroup(t *testing.T) {
	// Arrange
	ctx := context.Background()
	clk := newFakeClock(time.Unix(1700000000, 0))
	m := queue.NewManager(queue.WithClock(clk.Now))
	if err := m.CreateQueue("orders", queue.WithVisibilityTimeout(30*time.Second)); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	pubGroup(t, m, "orders", "cust-1", "a")
	d, err := m.Consume(ctx, "orders", "c1")
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}

	// Act
	clk.Advance(31 * time.Second)
	if n := m.Sweep(); n != 1 {
		t.Fatalf("Sweep reclaimed %d, want 1", n)
	}

	// Assert
	again, err := m.Consume(ctx, "orders", "c2")
	if err != nil {
		t.Fatalf("Consume (after sweep): %v", err)
	}
	if again == nil {
		t.Fatal("group still blocked after its delivery was reclaimed")
	}
	if got, want := string(again.Record.Value), "a"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// TestManager_Group_UngroupedUnaffected proves messages with no group
// keep the original unordered competing-consumer behavior.
func TestManager_Group_UngroupedUnaffected(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	for _, v := range []string{"a", "b"} {
		if err := m.Publish(ctx, "orders", proto.Record{Value: []byte(v)}); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}

	// Act
	first, err := m.Consume(ctx, "orders", "c1")
	if err != nil || first == nil {
		t.Fatalf("Consume(c1): d=%v err=%v", first, err)
	}
	second, err := m.Consume(ctx, "orders", "c2")

	// Assert
	if err != nil {
		t.Fatalf("Consume(c2): %v", err)
	}
	if second == nil {
		t.Fatal("ungrouped messages were serialized; want unrestricted parallel delivery")
	}
}

// TestManager_Group_MixedGroupedAndUngrouped proves neither stream
// starves the other when a queue carries both.
func TestManager_Group_MixedGroupedAndUngrouped(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	pubGroup(t, m, "orders", "cust-1", "grouped-1")
	pubGroup(t, m, "orders", "cust-1", "grouped-2")
	for _, v := range []string{"plain-1", "plain-2"} {
		if err := m.Publish(ctx, "orders", proto.Record{Value: []byte(v)}); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}

	// Act
	var got []string
	for range 4 {
		d, err := m.Consume(ctx, "orders", "c")
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
		if d == nil {
			break
		}
		got = append(got, string(d.Record.Value))
		if err := m.Ack(ctx, d.ID); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}

	// Assert
	if len(got) != 4 {
		t.Fatalf("got %d deliveries, want 4: %v", len(got), got)
	}
	gi1, gi2 := indexOf(got, "grouped-1"), indexOf(got, "grouped-2")
	if gi1 < 0 || gi2 < 0 || gi1 > gi2 {
		t.Errorf("grouped order violated: grouped-1 at %d, grouped-2 at %d (%v)", gi1, gi2, got)
	}
}

// TestManager_Group_DeadLetterReleasesGroup proves a message routed to
// the DLQ at its delivery cap does not leave its group wedged. Without
// this, one poison message stalls its group permanently.
func TestManager_Group_DeadLetterReleasesGroup(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("dlq"); err != nil {
		t.Fatalf("CreateQueue(dlq): %v", err)
	}
	if err := m.CreateQueue("orders",
		queue.WithMaxDeliveryCount(1), queue.WithDeadLetterQueue("dlq")); err != nil {
		t.Fatalf("CreateQueue(orders): %v", err)
	}
	pubGroup(t, m, "orders", "cust-1", "poison")
	pubGroup(t, m, "orders", "cust-1", "good")

	// Act
	d, err := m.Consume(ctx, "orders", "c1")
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}
	if err := m.Nack(ctx, d.ID); err != nil {
		t.Fatalf("Nack: %v", err)
	}

	// Assert
	next, err := m.Consume(ctx, "orders", "c1")
	if err != nil {
		t.Fatalf("Consume (after dead-letter): %v", err)
	}
	if next == nil {
		t.Fatal("group stayed blocked after its message dead-lettered — one poison message wedges the group forever")
	}
	if got, want := string(next.Record.Value), "good"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// TestManager_Group_SurfacedOnDelivery proves the group is reported
// back so a consumer can log or shard on it.
func TestManager_Group_SurfacedOnDelivery(t *testing.T) {
	// Arrange
	ctx := context.Background()
	m := queue.NewManager()
	if err := m.CreateQueue("orders"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	pubGroup(t, m, "orders", "cust-7", "a")

	// Act
	d, err := m.Consume(ctx, "orders", "c1")

	// Assert
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}
	if got, want := d.MessageGroup, "cust-7"; got != want {
		t.Errorf("MessageGroup: got %q, want %q", got, want)
	}
}

// A wire client cannot call WithMessageGroup — it only has the record.
// The reserved holocron.queue.group header is therefore the on-the-wire
// form of the option, and the manager must honour it so all four SDKs
// get group affinity without a new opcode.
func TestManager_MessageGroupFromReservedHeader(t *testing.T) {
	// Arrange
	m := queue.NewManager()
	defer func() { _ = m.Close() }()
	if err := m.CreateQueue("q"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	grouped := func(v string) proto.Record {
		return proto.Record{
			Value:   []byte(v),
			Headers: []proto.Header{{Key: proto.HeaderQueueGroup, Value: []byte("g1")}},
		}
	}

	// Act
	for _, v := range []string{"a", "b"} {
		if err := m.Publish(context.Background(), "q", grouped(v)); err != nil {
			t.Fatalf("Publish(%s): %v", v, err)
		}
	}
	first, err := m.Consume(context.Background(), "q", "c1")
	if err != nil || first == nil {
		t.Fatalf("Consume(c1): d=%v err=%v", first, err)
	}
	second, err := m.Consume(context.Background(), "q", "c2")

	// Assert
	if err != nil {
		t.Fatalf("Consume(c2): %v", err)
	}
	if first.MessageGroup != "g1" {
		t.Errorf("MessageGroup = %q, want %q (header not resolved to a group)", first.MessageGroup, "g1")
	}
	if second != nil {
		t.Errorf("second consumer got %q; the header-tagged group must stay blocked while a message is in flight", second.Record.Value)
	}
}

// An explicit WithMessageGroup must win over the header, so an
// in-process caller is never overridden by a header a producer stamped.
func TestManager_MessageGroupOptionOverridesHeader(t *testing.T) {
	// Arrange
	m := queue.NewManager()
	defer func() { _ = m.Close() }()
	if err := m.CreateQueue("q"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	r := proto.Record{
		Value:   []byte("a"),
		Headers: []proto.Header{{Key: proto.HeaderQueueGroup, Value: []byte("from-header")}},
	}

	// Act
	if err := m.Publish(context.Background(), "q", r, queue.WithMessageGroup("from-option")); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d, err := m.Consume(context.Background(), "q", "c1")

	// Assert
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}
	if d.MessageGroup != "from-option" {
		t.Errorf("MessageGroup = %q, want %q (option must win over header)", d.MessageGroup, "from-option")
	}
}

// Duplicate reserved headers resolve last-wins, matching how the
// broker resolves holocron.producer.* in producerIdempKey. Without a
// defined rule a duplicated header would pick a group at random.
func TestManager_MessageGroupDuplicateHeaderLastWins(t *testing.T) {
	// Arrange
	m := queue.NewManager()
	defer func() { _ = m.Close() }()
	if err := m.CreateQueue("q"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	r := proto.Record{
		Value: []byte("a"),
		Headers: []proto.Header{
			{Key: proto.HeaderQueueGroup, Value: []byte("first")},
			{Key: proto.HeaderQueueGroup, Value: []byte("last")},
		},
	}

	// Act
	if err := m.Publish(context.Background(), "q", r); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d, err := m.Consume(context.Background(), "q", "c1")

	// Assert
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}
	if d.MessageGroup != "last" {
		t.Errorf("MessageGroup = %q, want %q (duplicate headers must resolve last-wins)", d.MessageGroup, "last")
	}
}
