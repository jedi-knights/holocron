package sdk

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jedi-knights/holocron/proto"
)

// batcher accumulates records for one partition and flushes them on
// the first of: linger window expiry, batch-size fill, explicit Flush,
// or Close.
//
// Send callers wait for the flush to complete before they receive
// their assigned offset. Each pending record gets a result channel; on
// flush success, the batcher writes baseOffset+i into channel i.
//
// At most one flush is in flight per batcher at any time. When
// shouldFlush fires while a flush is already running, the new records
// are left on pending for the running flush loop to pick up on its
// next iteration — this bounds the goroutine count to one per
// partition regardless of record arrival rate, which is what keeps
// the shared TCP connection from being overwhelmed by a flush-
// goroutine stampede under high byte-rate linger workloads.
type batcher struct {
	producer *Producer
	pref     proto.PartitionRef

	mu       sync.Mutex
	pending  []proto.Record
	results  []chan batchResult
	timer    *time.Timer
	closed   bool
	flushing bool // one in-flight flush goroutine owns the batcher
}

type batchResult struct {
	offset int64
	err    error
}

func newBatcher(p *Producer, pref proto.PartitionRef) *batcher {
	return &batcher{producer: p, pref: pref}
}

// add enqueues r and waits for the eventual flush. Returns the broker-
// assigned offset.
func (b *batcher) add(ctx context.Context, r proto.Record) (int64, error) {
	resultCh := make(chan batchResult, 1)

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return 0, errors.New("sdk: batcher closed")
	}
	b.pending = append(b.pending, r)
	b.results = append(b.results, resultCh)
	shouldFlush := len(b.pending) >= b.producer.batchSize
	if !shouldFlush && b.timer == nil {
		b.startLingerTimerLocked()
	}
	b.mu.Unlock()

	if shouldFlush {
		b.ensureFlushLoop()
	}

	select {
	case res := <-resultCh:
		return res.offset, res.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// startLingerTimerLocked arms the linger-timer flush. Caller must hold
// b.mu. The timer's AfterFunc runs the flush in its own goroutine —
// tracked on the Producer's flushWG so Close can drain it. The Add
// here is balanced either by the AfterFunc's deferred Done (if the
// timer fires) or by stopLingerTimerLocked (if the timer is cancelled
// before firing).
func (b *batcher) startLingerTimerLocked() {
	b.producer.flushWG.Add(1)
	b.timer = time.AfterFunc(b.producer.linger, func() {
		defer b.producer.flushWG.Done()
		b.ensureFlushLoop()
	})
}

// ensureFlushLoop launches the single per-batcher flush goroutine if
// one isn't already running. Called by addNoWait / add when
// shouldFlush, and by the linger timer's AfterFunc. Idempotent — a
// concurrent caller that finds flushing=true leaves its records on
// pending for the running loop to pick up on its next iteration.
func (b *batcher) ensureFlushLoop() {
	b.mu.Lock()
	if b.flushing || b.closed {
		b.mu.Unlock()
		return
	}
	b.flushing = true
	b.mu.Unlock()
	b.producer.flushWG.Add(1)
	go func() {
		defer b.producer.flushWG.Done()
		_ = b.flushLoop(context.Background())
	}()
}

// flushLoop drains pending in sequential PublishBatch calls, each
// capped at batchSize records so a single wire frame stays bounded
// even if the record-arrival rate ran pending far above batchSize
// between iterations. One goroutine at a time per batcher — the
// whole point of the serialization.
func (b *batcher) flushLoop(ctx context.Context) error {
	for {
		b.mu.Lock()
		if len(b.pending) == 0 {
			b.flushing = false
			b.stopLingerTimerLocked()
			b.mu.Unlock()
			return nil
		}
		take := len(b.pending)
		if take > b.producer.batchSize {
			take = b.producer.batchSize
		}
		pending := b.pending[:take]
		results := b.results[:take]
		// Preserve the tail (anything beyond this iteration's batch).
		b.pending = append(b.pending[:0], b.pending[take:]...)
		b.results = append(b.results[:0], b.results[take:]...)
		if len(b.pending) == 0 {
			b.stopLingerTimerLocked()
		}
		b.mu.Unlock()

		if err := b.publishBatchAndResolve(ctx, pending, results); err != nil {
			b.mu.Lock()
			b.flushing = false
			b.mu.Unlock()
			return err
		}
	}
}

// publishBatchAndResolve sends one batch and writes results. Extracted
// from flushNow so flushLoop can reuse it.
func (b *batcher) publishBatchAndResolve(ctx context.Context, pending []proto.Record, results []chan batchResult) error {
	baseOffset, err := b.producer.transport.PublishBatch(ctx, b.pref, pending)
	if err != nil {
		for _, ch := range results {
			if ch == nil {
				b.producer.recordAsyncError(b.pref, err)
				continue
			}
			ch <- batchResult{err: err}
		}
		return err
	}
	if b.producer.acks == AcksDurable {
		if syncErr := b.producer.transport.Sync(ctx, b.pref); syncErr != nil {
			for _, ch := range results {
				if ch == nil {
					b.producer.recordAsyncError(b.pref, syncErr)
					continue
				}
				ch <- batchResult{err: syncErr}
			}
			return syncErr
		}
	}
	b.producer.sendCount.Add(int64(len(pending)))
	for i, ch := range results {
		if ch == nil {
			continue
		}
		ch <- batchResult{offset: baseOffset + int64(i)}
	}
	return nil
}

// stopLingerTimerLocked cancels an armed linger timer. Caller must
// hold b.mu. If Stop prevents the AfterFunc from firing, the pre-Add
// made by startLingerTimerLocked would never be matched by the body's
// deferred Done — we balance it here. Safe when b.timer is nil.
func (b *batcher) stopLingerTimerLocked() {
	if b.timer == nil {
		return
	}
	if b.timer.Stop() {
		b.producer.flushWG.Done()
	}
	b.timer = nil
}

// addNoWait enqueues r without registering a result channel. The
// caller doesn't block for the flush; flush errors increment the
// Producer's async-error counter rather than returning to the
// caller. Pairs with Producer.SendNoWait.
func (b *batcher) addNoWait(_ context.Context, r proto.Record) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return errors.New("sdk: batcher closed")
	}
	b.pending = append(b.pending, r)
	b.results = append(b.results, nil) // nil result ⇒ no waiter
	shouldFlush := len(b.pending) >= b.producer.batchSize
	if !shouldFlush && b.timer == nil {
		b.startLingerTimerLocked()
	}
	b.mu.Unlock()

	if shouldFlush {
		b.ensureFlushLoop()
	}
	return nil
}

// shutdown cancels the linger timer; pending records are abandoned with
// an error returned to their waiters. Call from Producer.Close after
// Flush if you want pending records persisted first.
func (b *batcher) shutdown() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	b.stopLingerTimerLocked()
	closedErr := errors.New("sdk: producer closed")
	for _, ch := range b.results {
		if ch == nil {
			b.producer.recordAsyncError(b.pref, closedErr)
			continue
		}
		ch <- batchResult{err: closedErr}
	}
	b.pending = nil
	b.results = nil
}
