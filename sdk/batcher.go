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

	mu sync.Mutex
	// pending and results are a parallel-slice deque. Records queued
	// but not yet handed to a flush live at indices [head, len). head
	// advances on dequeue; the slices compact back to zero-length when
	// fully drained. This avoids the O(remaining) shift that
	// append(slice[:0], slice[take:]...) would do per flush.
	pending  []proto.Record
	results  []chan batchResult
	head     int
	timer    *time.Timer
	closed   bool
	flushing bool // one in-flight flush goroutine owns the batcher
	// inFlightSubs counts flush sub-goroutines that have been spawned
	// and not yet finished. The flush loop needs this separately from
	// its WaitGroup because it must distinguish "idle, safe to exit"
	// from "idle, but batches are still out" without blocking on the
	// latter — see flushLoop.
	inFlightSubs int

	// wake carries an edge-triggered "batcher state changed" signal to
	// a flush loop parked on the drained branch: a record was queued,
	// or a sub-goroutine finished. Buffered depth 1 and sent
	// non-blockingly, so a signal is never lost and never blocks the
	// sender; a coalesced or stale wake is harmless because the loop
	// re-reads the real state under the lock.
	wake chan struct{}
}

// queuedLocked returns the number of records waiting to be flushed.
// Caller must hold b.mu.
func (b *batcher) queuedLocked() int { return len(b.pending) - b.head }

type batchResult struct {
	offset int64
	err    error
}

func newBatcher(p *Producer, pref proto.PartitionRef) *batcher {
	return &batcher{producer: p, pref: pref, wake: make(chan struct{}, 1)}
}

// signalWake nudges a flush loop parked on the drained branch. Safe to
// call with or without b.mu held, and from any goroutine. The send is
// non-blocking: a full buffer already means "state changed, re-check",
// which is all a second signal would say.
func (b *batcher) signalWake() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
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
	shouldFlush := b.queuedLocked() >= b.producer.batchSize
	if !shouldFlush && b.timer == nil {
		b.startLingerTimerLocked()
	}
	b.mu.Unlock()
	// A loop already running may be parked waiting for work; tell it
	// there is some. ensureFlushLoop below only helps when no loop is
	// running at all.
	b.signalWake()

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

// flushLoop drains pending in PublishBatch calls, each capped at
// batchSize records so a single wire frame stays bounded even if the
// record-arrival rate ran pending far above batchSize between
// iterations. One flushLoop goroutine per batcher is still the
// invariant, but it can have up to WithMaxInFlight batches running
// concurrently via spawn-and-await sub-goroutines — the
// serialization that matters is "only one flushLoop" (prevents the
// spawn-per-shouldFlush stampede), not "only one in-flight RPC."
//
// Ordering caveat: with maxInFlight > 1, the broker's arrival order
// of concurrent sub-goroutines is best-effort — Go's scheduler
// picks which goroutine wins the shared conn writeMu first.
// Callers that need strict per-partition append order should keep
// maxInFlight at the default of 1, matching Kafka's
// max.in.flight.requests.per.connection default-5-but-set-1-for-order
// semantics.
func (b *batcher) flushLoop(ctx context.Context) error {
	maxInFlight := 1
	if cap(b.producer.inFlight) > 0 {
		maxInFlight = cap(b.producer.inFlight)
	}
	slots := make(chan struct{}, maxInFlight)
	var subWG sync.WaitGroup
	for {
		b.mu.Lock()
		if b.queuedLocked() == 0 {
			// Nothing queued right now, but batches may still be out.
			// Do not barrier on them: records can arrive while they
			// run, and since flushing is still true no other
			// goroutine will start a loop to carry them. Park until
			// the first of "a record arrived" or "a batch finished",
			// then re-evaluate — which keeps the remaining slots
			// usable instead of idling until the pipeline fully
			// drains.
			if b.inFlightSubs > 0 {
				b.mu.Unlock()
				select {
				case <-b.wake:
					continue
				case <-ctx.Done():
					// Shutting down. Drain and exit rather than
					// looping: ctx.Done() stays ready, so continuing
					// here would spin until the batches land.
				}
				subWG.Wait()
				b.mu.Lock()
				b.flushing = false
				b.stopLingerTimerLocked()
				b.mu.Unlock()
				return ctx.Err()
			}
			b.mu.Unlock()
			// Genuinely idle: nothing queued and nothing in flight.
			// Wait anyway so a sub-goroutine that decremented the
			// counter but has not yet returned is finished before we
			// clear flushing — a later shouldFlush can then relaunch
			// the loop cleanly.
			subWG.Wait()
			b.mu.Lock()
			if b.queuedLocked() > 0 {
				// A record arrived between the Unlock and the Wait.
				b.mu.Unlock()
				continue
			}
			b.flushing = false
			b.stopLingerTimerLocked()
			b.mu.Unlock()
			return nil
		}
		take := b.queuedLocked()
		if take > b.producer.batchSize {
			take = b.producer.batchSize
		}
		// Copy into a fresh batch so a later compaction (or a
		// concurrent append that grows the backing array) can't
		// alias into the slice we hand to the sub-goroutine.
		batch := make([]proto.Record, take)
		copy(batch, b.pending[b.head:b.head+take])
		results := make([]chan batchResult, take)
		copy(results, b.results[b.head:b.head+take])
		b.head += take
		if b.head >= len(b.pending) {
			// Fully drained — reset both slices to reuse the
			// backing arrays and bound len(pending) growth.
			b.pending = b.pending[:0]
			b.results = b.results[:0]
			b.head = 0
			b.stopLingerTimerLocked()
		}
		b.mu.Unlock()

		// Acquire a slot. With maxInFlight > 1 this lets the next
		// loop iteration enqueue the next batch before the current
		// one's ack lands — the pipelining win.
		slots <- struct{}{}
		b.mu.Lock()
		b.inFlightSubs++
		b.mu.Unlock()
		subWG.Add(1)
		// Deferred cleanup runs LIFO, so subWG.Done lands last: by the
		// time Wait returns, every sub-goroutine has already dropped
		// its slot and left the count, which is what makes the
		// drain-and-exit path above safe.
		go func(batch []proto.Record, results []chan batchResult) {
			defer subWG.Done()
			defer func() {
				b.mu.Lock()
				b.inFlightSubs--
				b.mu.Unlock()
				<-slots
				// A freed slot is news to a parked loop.
				b.signalWake()
			}()
			_ = b.publishBatchAndResolve(ctx, batch, results)
		}(batch, results)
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
	shouldFlush := b.queuedLocked() >= b.producer.batchSize
	if !shouldFlush && b.timer == nil {
		b.startLingerTimerLocked()
	}
	b.mu.Unlock()
	b.signalWake() // see add.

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
	for _, ch := range b.results[b.head:] {
		if ch == nil {
			b.producer.recordAsyncError(b.pref, closedErr)
			continue
		}
		ch <- batchResult{err: closedErr}
	}
	b.pending = nil
	b.results = nil
	b.head = 0
}
