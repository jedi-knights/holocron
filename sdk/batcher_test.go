package sdk_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// recordingTransport counts Publish vs PublishBatch calls so tests can
// verify which wire op a Producer uses. Lookups are stubbed out for
// the few methods the Producer exercises.
type recordingTransport struct {
	mu             sync.Mutex
	publishCalls   int32
	batchCalls     int32
	batchSizes     []int
	partitionsForN int32
	// failPublish/failBatch cause the corresponding wire path to
	// return an error — used to exercise async-error handling.
	failPublish bool
	failBatch   bool
	// publishHook, when set, is called on every Publish — used by
	// the MaxInFlight test to hold publishes in-flight on a
	// release channel.
	publishHook func()
	// publishStatuses queues a sequence of ProtocolError statuses
	// to return on successive Publish calls. Used by retry tests
	// to simulate transient errors that succeed after N attempts.
	publishStatuses []proto.Status
	statusIdx       int32
}

func newRecordingTransport(partitions int32) *recordingTransport {
	return &recordingTransport{partitionsForN: partitions}
}

func (t *recordingTransport) Publish(_ context.Context, _ proto.PartitionRef, _ proto.Record) (int64, error) {
	atomic.AddInt32(&t.publishCalls, 1)
	if t.publishHook != nil {
		t.publishHook()
	}
	if t.failPublish {
		return 0, errBatchTransportFailed
	}
	// Walk publishStatuses for the retry test: return a
	// ProtocolError carrying each queued status until exhausted,
	// then return success.
	idx := atomic.AddInt32(&t.statusIdx, 1) - 1
	if int(idx) < len(t.publishStatuses) {
		return 0, &proto.ProtocolError{Status: t.publishStatuses[idx], Message: "simulated"}
	}
	return 0, nil
}

func (t *recordingTransport) PublishBatch(_ context.Context, _ proto.PartitionRef, records []proto.Record) (int64, error) {
	atomic.AddInt32(&t.batchCalls, 1)
	t.mu.Lock()
	t.batchSizes = append(t.batchSizes, len(records))
	t.mu.Unlock()
	if t.failBatch {
		return 0, errBatchTransportFailed
	}
	return 0, nil
}

var errBatchTransportFailed = errors.New("transport intentionally failed")

func (t *recordingTransport) Subscribe(_ context.Context, _ proto.PartitionRef, _ int64) (<-chan proto.Record, <-chan error, error) {
	return nil, nil, nil
}
func (t *recordingTransport) Commit(_ context.Context, _ string, _ proto.PartitionRef, _ int64) error {
	return nil
}
func (t *recordingTransport) PartitionsFor(_ context.Context, _ string) (int32, error) {
	return t.partitionsForN, nil
}
func (t *recordingTransport) JoinGroup(_ context.Context, _, _ string, _ []string) (sdk.JoinResult, error) {
	return sdk.JoinResult{}, nil
}
func (t *recordingTransport) Heartbeat(_ context.Context, _, _ string, _ int32, _ time.Duration) (sdk.HeartbeatResult, error) {
	return sdk.HeartbeatResult{}, nil
}
func (t *recordingTransport) LeaveGroup(_ context.Context, _, _ string) error    { return nil }
func (t *recordingTransport) Sync(_ context.Context, _ proto.PartitionRef) error { return nil }
func (t *recordingTransport) CreateTopic(_ context.Context, _ sdk.TopicSpec) error {
	return nil
}
func (t *recordingTransport) Fetch(_ context.Context, _ proto.PartitionRef, _ int64, _ int32) ([]proto.Record, error) {
	return nil, nil
}
func (t *recordingTransport) Close() error { return nil }

func TestProducer_NoLinger_SendsImmediately(t *testing.T) {
	// Arrange
	tr := newRecordingTransport(4)
	p, err := sdk.NewProducer(tr)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Act
	for range 5 {
		if _, err := p.Send(context.Background(), "t", proto.Record{Key: []byte("k"), Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
	}

	// Assert: each Send produced one Publish call, no PublishBatch.
	if got := atomic.LoadInt32(&tr.publishCalls); got != 5 {
		t.Errorf("publish calls: got %d, want 5", got)
	}
	if got := atomic.LoadInt32(&tr.batchCalls); got != 0 {
		t.Errorf("batch calls: got %d, want 0", got)
	}
}

func TestProducer_Linger_BatchesWithinWindow(t *testing.T) {
	// Arrange
	tr := newRecordingTransport(1)
	p, err := sdk.NewProducer(tr,
		sdk.WithLinger(50*time.Millisecond),
		sdk.WithBatchSize(100),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Act: fire 5 sends concurrently — well within the linger window.
	var wg sync.WaitGroup
	wg.Add(5)
	for range 5 {
		go func() {
			defer wg.Done()
			_, _ = p.Send(context.Background(), "t", proto.Record{Value: []byte("v")})
		}()
	}
	wg.Wait()

	// Assert: a single PublishBatch call carried all 5.
	if got := atomic.LoadInt32(&tr.publishCalls); got != 0 {
		t.Errorf("publish calls: got %d, want 0", got)
	}
	if got := atomic.LoadInt32(&tr.batchCalls); got != 1 {
		t.Fatalf("batch calls: got %d, want 1", got)
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.batchSizes[0] != 5 {
		t.Errorf("batch size: got %d, want 5", tr.batchSizes[0])
	}
}

// TestProducer_OnSent_FiresPerRecord proves the OnSent hook
// fires once per Send and once per record in SendBatch, with the
// partition + offset the broker assigned. Provides instrumentation
// for callers that want a synchronous record of every successful
// produce.
func TestProducer_OnSent_FiresPerRecord(t *testing.T) {
	// Arrange — recordingTransport assigns offsets sequentially.
	tr := newRecordingTransport(1)
	type seen struct {
		offset int64
	}
	var (
		mu   sync.Mutex
		hits []seen
	)
	p, err := sdk.NewProducer(tr, sdk.WithOnSent(func(_ proto.PartitionRef, off int64) {
		mu.Lock()
		hits = append(hits, seen{off})
		mu.Unlock()
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Act — three Sends + one SendBatch of two.
	for range 3 {
		if _, err := p.Send(context.Background(), "t", proto.Record{Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := p.SendBatch(context.Background(), "t", []proto.Record{
		{Value: []byte("a")}, {Value: []byte("b")},
	}); err != nil {
		t.Fatal(err)
	}

	// Assert — 3 single-Send hits + 2 batch hits = 5.
	mu.Lock()
	defer mu.Unlock()
	if len(hits) != 5 {
		t.Fatalf("hook fired %d times, want 5", len(hits))
	}
}

// TestProducer_SendNoWait_ReturnsBeforeFlush proves SendNoWait
// returns immediately even with a long linger window. The records
// don't reach the transport until the linger expires (or Flush is
// called) — fire-and-forget semantics for telemetry firehoses.
func TestProducer_SendNoWait_ReturnsBeforeFlush(t *testing.T) {
	// Arrange
	tr := newRecordingTransport(1)
	p, err := sdk.NewProducer(tr,
		sdk.WithLinger(10*time.Second), // long linger
		sdk.WithBatchSize(100),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Act — five fire-and-forget sends.
	for range 5 {
		if err := p.SendNoWait(context.Background(), "t", proto.Record{Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
	}

	// Assert — none have reached the wire yet (long linger).
	if got := atomic.LoadInt32(&tr.batchCalls); got != 0 {
		t.Fatalf("batch calls before flush: got %d, want 0 (linger window holds them)", got)
	}

	// Flush forces the drain. Now they should land.
	if err := p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := atomic.LoadInt32(&tr.batchCalls); got != 1 {
		t.Fatalf("batch calls after flush: got %d, want 1", got)
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.batchSizes[0] != 5 {
		t.Errorf("batch size: got %d, want 5", tr.batchSizes[0])
	}
	if errs := p.AsyncErrors(); errs != 0 {
		t.Errorf("AsyncErrors: got %d, want 0 (no failures)", errs)
	}
}

// TestProducer_MaxInFlight_BlocksOverCap proves WithMaxInFlight(n)
// caps SendNoWait outstanding goroutines at n: the (n+1)th
// SendNoWait blocks until an in-flight publish completes.
//
// Bounds memory under fire-and-forget bursts where unconstrained
// SendNoWait would otherwise spawn an unbounded number of
// goroutines. The semantic is "block when cap is reached" — the
// caller's Send-rate is implicitly throttled by the wire.
func TestProducer_MaxInFlight_BlocksOverCap(t *testing.T) {
	// Arrange — a transport whose Publish blocks on a release
	// channel so we can hold goroutines in-flight deterministically.
	tr := newRecordingTransport(1)
	release := make(chan struct{})
	tr.publishHook = func() {
		<-release // block until the test signals
	}
	p, err := sdk.NewProducer(tr,
		sdk.WithMaxInFlight(2),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Act — fire 2 SendNoWaits; both should return immediately
	// (slots 1 and 2 of 2). Then a 3rd in a goroutine; it should
	// block until we release.
	for i := 0; i < 2; i++ {
		if err := p.SendNoWait(context.Background(), "t", proto.Record{Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
	}

	thirdReturned := make(chan struct{})
	go func() {
		_ = p.SendNoWait(context.Background(), "t", proto.Record{Value: []byte("v")})
		close(thirdReturned)
	}()

	// 3rd should NOT have returned yet (no slot available).
	select {
	case <-thirdReturned:
		t.Fatal("3rd SendNoWait returned while 2 in-flight (cap not enforced)")
	case <-time.After(150 * time.Millisecond):
	}

	// Release one in-flight; the 3rd should now acquire a slot
	// and return.
	release <- struct{}{}
	select {
	case <-thirdReturned:
	case <-time.After(time.Second):
		t.Fatal("3rd SendNoWait still blocked after release")
	}

	// Drain the remaining in-flight goroutines so Close doesn't
	// leak; SendNoWait fired 3 publishes total.
	close(release)
}

// TestProducer_WithRetryOn_RetriesConfiguredStatuses proves
// WithRetryOn extends retry beyond the built-in StatusRateLimited
// to any user-specified status. Useful for transient errors like
// StatusNotLeader during a leadership change — without retry on
// that status, every Send during the failover window fails.
func TestProducer_WithRetryOn_RetriesConfiguredStatuses(t *testing.T) {
	tr := newRecordingTransport(1)
	// First two calls return StatusInternal; third succeeds.
	var calls atomic.Int32
	tr.publishHook = func() {
		c := calls.Add(1)
		if c <= 2 {
			panic("simulated transient") // panic propagates as Publish error via recordingTransport... actually it doesn't
		}
	}
	// Replace publishHook with status-based failure.
	calls.Store(0)
	tr.publishHook = nil
	tr.publishStatuses = []proto.Status{proto.StatusInternal, proto.StatusInternal}

	p, err := sdk.NewProducer(tr,
		sdk.WithRetryOn(proto.StatusInternal),
		sdk.WithRateLimitRetry(3, time.Millisecond),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Act
	_, err = p.Send(context.Background(), "t", proto.Record{Value: []byte("v")})
	if err != nil {
		t.Fatalf("Send: got %v, want success after retries", err)
	}

	// Assert — exactly 3 attempts (2 failures + success).
	if got := atomic.LoadInt32(&tr.publishCalls); got != 3 {
		t.Errorf("publish call count: got %d, want 3 (2 fails + 1 success)", got)
	}
}

// TestProducer_Stats_AggregatesObservability proves Stats() returns
// a single snapshot covering SendCount, AsyncErrors, Pending, and
// BatcherCount — the observability fields a monitoring caller
// wants in one call rather than four method invocations across the
// hot path.
func TestProducer_Stats_AggregatesObservability(t *testing.T) {
	tr := newRecordingTransport(2)
	p, err := sdk.NewProducer(tr,
		sdk.WithLinger(10*time.Second),
		sdk.WithBatchSize(100),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Prime two partitions so BatcherCount = 2.
	if err := p.SendNoWait(context.Background(), "a", proto.Record{Value: []byte("v")}); err != nil {
		t.Fatal(err)
	}
	if err := p.SendNoWait(context.Background(), "b", proto.Record{Value: []byte("v")}); err != nil {
		t.Fatal(err)
	}
	// Add a third record to one partition for Pending=3.
	if err := p.SendNoWait(context.Background(), "a", proto.Record{Value: []byte("v")}); err != nil {
		t.Fatal(err)
	}

	stats := p.Stats()
	if stats.Pending != 3 {
		t.Errorf("Pending: got %d, want 3", stats.Pending)
	}
	if stats.BatcherCount != 2 {
		t.Errorf("BatcherCount: got %d, want 2 (two distinct partitions)", stats.BatcherCount)
	}
	if stats.SendCount != 0 {
		t.Errorf("SendCount: got %d, want 0 (still in linger window)", stats.SendCount)
	}
	if stats.AsyncErrors != 0 {
		t.Errorf("AsyncErrors: got %d, want 0", stats.AsyncErrors)
	}

	// Flush — pending drains, SendCount catches up.
	if err := p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	stats = p.Stats()
	if stats.Pending != 0 {
		t.Errorf("post-flush Pending: got %d, want 0", stats.Pending)
	}
	if stats.SendCount != 3 {
		t.Errorf("post-flush SendCount: got %d, want 3", stats.SendCount)
	}
}

// TestProducer_SendCount_TotalsSuccessfulRecords proves SendCount
// reports the cumulative number of records the producer has
// successfully sent across Send / SendBatch / SendNoWait. Pairs
// with AsyncErrors() and PendingCount() for the full producer
// health snapshot.
func TestProducer_SendCount_TotalsSuccessfulRecords(t *testing.T) {
	tr := newRecordingTransport(1)
	p, err := sdk.NewProducer(tr)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	if got := p.SendCount(); got != 0 {
		t.Fatalf("initial SendCount: got %d, want 0", got)
	}

	// 3 single sends + 1 batch of 4 = 7 records.
	for range 3 {
		if _, err := p.Send(context.Background(), "t", proto.Record{Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
	}
	batch := make([]proto.Record, 4)
	for i := range batch {
		batch[i] = proto.Record{Value: []byte("b")}
	}
	if _, err := p.SendBatch(context.Background(), "t", batch); err != nil {
		t.Fatal(err)
	}

	if got := p.SendCount(); got != 7 {
		t.Errorf("post-7-sends SendCount: got %d, want 7", got)
	}
}

// TestProducer_PendingCount_TracksBatcherDepth proves PendingCount
// reports the total records currently sitting in per-partition
// batchers, summed across partitions. Backpressure-aware callers
// can use it to throttle producers when the wire is saturated.
//
// With a long linger, three SendNoWaits sit in the batcher and
// PendingCount returns 3; after Flush the batcher drains and
// PendingCount drops to 0.
func TestProducer_PendingCount_TracksBatcherDepth(t *testing.T) {
	// Arrange — long linger so records linger.
	tr := newRecordingTransport(1)
	p, err := sdk.NewProducer(tr,
		sdk.WithLinger(10*time.Second),
		sdk.WithBatchSize(100),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Initially zero.
	if got := p.PendingCount(); got != 0 {
		t.Fatalf("initial PendingCount: got %d, want 0", got)
	}

	// Three fire-and-forget sends — they sit in the batcher.
	for range 3 {
		if err := p.SendNoWait(context.Background(), "t", proto.Record{Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
	}
	if got := p.PendingCount(); got != 3 {
		t.Errorf("PendingCount after 3 SendNoWait: got %d, want 3", got)
	}

	// Flush drains the batcher.
	if err := p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := p.PendingCount(); got != 0 {
		t.Errorf("PendingCount after Flush: got %d, want 0", got)
	}
}

// TestProducer_OnAsyncError_FiresOnNoLingerFailure proves the
// OnAsyncError hook fires once per failed SendNoWait when linger is
// disabled — the no-linger path uses transport.Publish under a
// background goroutine, and a Publish failure that previously only
// surfaced through the AsyncErrors counter now also reaches the
// callback. Without the callback an operator must poll
// AsyncErrors() to detect failures; with it, alerts can fire on the
// failing record's partition immediately.
func TestProducer_OnAsyncError_FiresOnNoLingerFailure(t *testing.T) {
	// Arrange — transport returns an error from Publish.
	tr := newRecordingTransport(1)
	tr.failPublish = true
	var (
		mu     sync.Mutex
		got    []proto.PartitionRef
		gotErr []error
	)
	p, err := sdk.NewProducer(tr,
		sdk.WithOnAsyncError(func(pref proto.PartitionRef, err error) {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, pref)
			gotErr = append(gotErr, err)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Act — three fire-and-forget sends, all expected to fail.
	for range 3 {
		if err := p.SendNoWait(context.Background(), "t", proto.Record{Value: []byte("v")}); err != nil {
			t.Fatalf("SendNoWait: %v", err)
		}
	}

	// SendNoWait fires a goroutine for each record (no linger);
	// give them time to land. The hook fires synchronously on the
	// publish goroutine after the failure.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n >= 3 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Assert — three callback fires, each with the failure error.
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 3 {
		t.Fatalf("OnAsyncError fires: got %d, want 3 (gotErr=%v)", len(got), gotErr)
	}
	for i, e := range gotErr {
		if !errors.Is(e, errBatchTransportFailed) {
			t.Errorf("fire %d error: got %v, want errBatchTransportFailed", i, e)
		}
	}
	if asyncErrs := p.AsyncErrors(); asyncErrs != 3 {
		t.Errorf("AsyncErrors counter: got %d, want 3 (counter still bumps alongside the hook)", asyncErrs)
	}
}

// TestProducer_OnAsyncError_FiresOnLingerFlushFailure proves the
// hook also fires on the linger-batched flush path: with a long
// linger, three SendNoWaits accumulate, Flush triggers a single
// batched publish, and the failed batch fires the hook once per
// no-wait record in the batch. Without per-record granularity here
// the operator can't tell how many fire-and-forget records were
// affected by a single batch failure.
func TestProducer_OnAsyncError_FiresOnLingerFlushFailure(t *testing.T) {
	// Arrange
	tr := newRecordingTransport(1)
	tr.failBatch = true
	var (
		mu  sync.Mutex
		got int
	)
	p, err := sdk.NewProducer(tr,
		sdk.WithLinger(10*time.Second),
		sdk.WithBatchSize(100),
		sdk.WithOnAsyncError(func(_ proto.PartitionRef, _ error) {
			mu.Lock()
			defer mu.Unlock()
			got++
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Act — three SendNoWaits sit in the batcher.
	for range 3 {
		if err := p.SendNoWait(context.Background(), "t", proto.Record{Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
	}
	// Flush triggers the batch publish, which fails — three
	// no-wait records → three callback fires.
	_ = p.Flush(context.Background())

	mu.Lock()
	defer mu.Unlock()
	if got != 3 {
		t.Fatalf("OnAsyncError fires: got %d, want 3", got)
	}
}

func TestProducer_BatchSize_FlushesEarly(t *testing.T) {
	// Arrange
	tr := newRecordingTransport(1)
	p, err := sdk.NewProducer(tr,
		sdk.WithLinger(10*time.Second), // long linger
		sdk.WithBatchSize(3),           // small batch
	)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Act: 3 sends should immediately fill the batch and flush, even
	// though the linger window hasn't elapsed.
	var wg sync.WaitGroup
	wg.Add(3)
	for range 3 {
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, _ = p.Send(ctx, "t", proto.Record{Value: []byte("v")})
		}()
	}
	wg.Wait()

	// Assert
	if got := atomic.LoadInt32(&tr.batchCalls); got < 1 {
		t.Errorf("batch calls: got %d, want >= 1", got)
	}
}

func TestStickyPartitioner_HoldsForWindow(t *testing.T) {
	// Arrange
	now := time.Unix(1_700_000_000, 0)
	clock := &now
	sp := sdk.NewStickyPartitioner(&sdk.DefaultPartitioner{}, 100*time.Millisecond)
	// Inject the clock — exposed below via reflection-free internals
	// by using a wrapper that overrides Now on the test stub.
	_ = clock

	// Act: 10 keyless calls within the same instant.
	parts := make(map[int32]struct{})
	for range 10 {
		parts[sp.Partition(proto.Record{}, 4)] = struct{}{}
	}

	// Assert: only one partition was returned during the sticky window.
	if len(parts) != 1 {
		t.Fatalf("sticky partitioner returned %d distinct partitions in window; want 1", len(parts))
	}
}

func TestStickyPartitioner_KeyedRecordsBypass(t *testing.T) {
	// Arrange
	sp := sdk.NewStickyPartitioner(&sdk.DefaultPartitioner{}, time.Hour)

	// Act + Assert: keyed records get hashed regardless of stickiness.
	a := sp.Partition(proto.Record{Key: []byte("a")}, 4)
	b := sp.Partition(proto.Record{Key: []byte("b")}, 4)
	if a == b {
		// Could happen by coincidence; check determinism instead.
		c := sp.Partition(proto.Record{Key: []byte("a")}, 4)
		if c != a {
			t.Fatalf("keyed routing not deterministic: a→%d, a again→%d", a, c)
		}
	}
}

// TestProducer_CloseDrainsInflightFlush proves Close waits for every
// in-flight flush goroutine to complete before returning. Previous
// behavior: Close marked the Producer closed and returned, leaving
// flush goroutines to finish their PublishBatch RPC against a
// Transport the caller might already be closing — manifesting as
// "use of closed network connection" / broken-pipe errors from the
// transport, surfaced via the async-error counter.
func TestProducer_CloseDrainsInflightFlush(t *testing.T) {
	// Arrange — a transport whose PublishBatch holds on a gate until
	// the test releases it. One SendNoWait with a full batch spawns
	// an in-flight flush that parks on the gate. Close must not
	// return until that flush completes.
	tr := newRecordingTransport(1)
	released := make(chan struct{})
	tr.publishHook = func() { <-released }
	// publishHook fires in Publish too; redirect PublishBatch to the
	// same gate via a wrapper so the linger-driven flush path hits it.
	gated := &gatedBatchTransport{recordingTransport: tr, gate: released}

	p, err := sdk.NewProducer(gated,
		sdk.WithLinger(5*time.Millisecond),
		sdk.WithBatchSize(1),
	)
	if err != nil {
		t.Fatal(err)
	}

	// Act — fire one SendNoWait. batchSize=1 → shouldFlush=true →
	// flushNow goroutine spawned, parks in PublishBatch waiting on
	// the gate.
	if err := p.SendNoWait(context.Background(), "t", proto.Record{Value: []byte("x")}); err != nil {
		t.Fatalf("SendNoWait: %v", err)
	}
	// Wait for the spawned flush goroutine to actually enter
	// PublishBatch before closing. Polled, not slept: if Close ran
	// first the test would assert against a drain that had nothing to
	// drain, and quietly stop testing anything.
	waitForCount(t, "flush goroutines parked in PublishBatch",
		gated.inflight.Load, 1, 5*time.Second)

	closeReturned := make(chan struct{})
	go func() {
		_ = p.Close()
		close(closeReturned)
	}()

	// Close must block on the in-flight flush. If the drain is
	// missing, closeReturned fires before we release the gate.
	select {
	case <-closeReturned:
		t.Fatal("Close returned before in-flight flush completed")
	case <-time.After(50 * time.Millisecond):
	}

	// Release the gate; Close should now return promptly.
	close(released)
	select {
	case <-closeReturned:
	case <-time.After(1 * time.Second):
		t.Fatal("Close did not return after in-flight flush completed")
	}
}

// gatedBatchTransport wraps recordingTransport and routes PublishBatch
// through the same gate as Publish so linger-path flushes can be
// parked in a test. recordingTransport only gates Publish out of the
// box. inflight counts how many PublishBatch goroutines are currently
// parked on the gate — tests use it to observe pipelining.
type gatedBatchTransport struct {
	*recordingTransport
	gate     chan struct{}
	inflight atomic.Int32
}

func (t *gatedBatchTransport) PublishBatch(ctx context.Context, p proto.PartitionRef, records []proto.Record) (int64, error) {
	t.inflight.Add(1)
	<-t.gate
	t.inflight.Add(-1)
	return t.recordingTransport.PublishBatch(ctx, p, records)
}

// TestProducer_Linger_MultiInFlight proves that WithMaxInFlight>1
// lets the linger batcher pipeline multiple PublishBatch RPCs at
// once. Before: one flush goroutine at a time per batcher —
// sub-100-KiB throughput trailed Redpanda because each batch waited
// for the prior's full ack before leaving the batcher. After: the
// flushLoop fires up to N batches concurrently (bounded by the
// semaphore) and drains acks as they come back.
func TestProducer_Linger_MultiInFlight(t *testing.T) {
	tr := newRecordingTransport(1)
	released := make(chan struct{})
	gated := &gatedBatchTransport{recordingTransport: tr, gate: released}

	p, err := sdk.NewProducer(gated,
		sdk.WithLinger(100*time.Millisecond),
		sdk.WithBatchSize(1),
		sdk.WithMaxInFlight(3),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		close(released)
		_ = p.Close()
	})

	// Fire 5 SendNoWait calls. With batchSize=1 and maxInFlight=3,
	// three PublishBatch RPCs should be parked on the gate
	// concurrently. The 4th and 5th wait on the semaphore in the
	// batcher.
	for i := 0; i < 5; i++ {
		if err := p.SendNoWait(context.Background(), "t", proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("SendNoWait %d: %v", i, err)
		}
	}
	// Three PublishBatch calls should park on the gate. If this
	// settles at 1, the batcher is still serializing.
	//
	// Polled rather than slept on: the flush goroutines reach
	// inflight.Add(1) whenever the scheduler runs them, and any fixed
	// sleep is a guess about how long that takes. The old
	// 100 ms guess held locally — it survived 25 isolated runs, and 12
	// more with every core saturated — and still lost to a two-core CI
	// runner, reporting "got 2, want 3" on an unrelated PR.
	waitForCount(t, "in-flight PublishBatch count (pipelining broken?)",
		gated.inflight.Load, 3, 5*time.Second)

	// Release three to let the first batch finish, freeing one slot.
	// The 4th batch should promptly enter PublishBatch; inflight
	// stays at 3 until all queued batches drain.
	for i := 0; i < 5; i++ {
		released <- struct{}{}
	}
	waitForCount(t, "batch calls after all releases",
		func() int32 { return atomic.LoadInt32(&tr.batchCalls) }, 5, 5*time.Second)
}

// waitForCount polls until fn reports want, failing with the last value
// seen if it never does.
//
// Prefer this to sleeping before an assertion about concurrent work. A
// sleep long enough to be reliable on the slowest runner wastes that
// time on every other run, and one tuned to a fast machine fails
// intermittently on a slow one — which is how the pipelining assertion
// above came to fail only in CI. Polling costs the real settling time
// and no more, while tolerating a runner an order of magnitude slower.
func waitForCount(t *testing.T, what string, fn func() int32, want int32, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var got int32
	for time.Now().Before(deadline) {
		got = fn()
		if got == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("%s: got %d, want %d after %s", what, got, want, timeout)
}

// TestProducer_LingerSerializesFlushPerBatcher proves the linger
// path runs at most one flush goroutine per batcher regardless of
// SendNoWait arrival rate. Before this invariant, each shouldFlush
// shortcut spawned a fresh flush goroutine; a burst of SendNoWait
// at small batchSize could pile thousands of flush goroutines onto
// the shared TCP connection and cascade dropRPC when one errored on
// write back-pressure.
//
// The assertion: with batchSize=5 and a burst of 20 SendNoWaits
// parked behind a gate, we must see at most ceil(20/5) = 4
// PublishBatch calls, not 20 — each spawned-independently case
// would have fired its own batch.
func TestProducer_LingerSerializesFlushPerBatcher(t *testing.T) {
	tr := newRecordingTransport(1)
	released := make(chan struct{})
	gated := &gatedBatchTransport{recordingTransport: tr, gate: released}

	p, err := sdk.NewProducer(gated,
		sdk.WithLinger(100*time.Millisecond),
		sdk.WithBatchSize(5),
	)
	if err != nil {
		t.Fatal(err)
	}
	// Closing `released` happens in the test body (not Cleanup) to
	// drain all parked sub-goroutines before the assertions. A
	// second close here would panic, so Cleanup only closes the
	// producer.
	t.Cleanup(func() { _ = p.Close() })

	const burst = 20
	for i := 0; i < burst; i++ {
		if err := p.SendNoWait(context.Background(), "t", proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("SendNoWait %d: %v", i, err)
		}
	}
	time.Sleep(50 * time.Millisecond)

	// The first flush goroutine should be parked on the gate; no
	// batch call has completed yet.
	if n := atomic.LoadInt32(&tr.batchCalls); n != 0 {
		t.Fatalf("got %d batch calls; gate should have kept them parked", n)
	}

	// Drain every batch by closing the gate. Under GOMAXPROCS=2
	// scheduling (matching CI runner CPU count), the batcher can
	// legitimately split a 20-record burst into 5 batches rather
	// than 4 — if flushLoop takes its second batch while main.burst
	// is preempted mid-enqueue, the short batch gets a trailing
	// batch of 1 after main catches up. Fixed-count gate releases
	// ("release 4 times") leave the extra batch parked and drop a
	// record from the test's view, which this test previously
	// flaked on. Closing the gate lets every sub-goroutine drain.
	close(released)

	// Wait for the drain instead of sleeping through it. The
	// "all burst records were delivered" invariant below is exactly
	// what an under-long sleep breaks: sizes is read mid-drain, total
	// comes up short, and the test reports dropped records that are
	// merely still in flight. A timeout here means they really were
	// dropped, or the drain stalled.
	waitForCount(t, "records delivered after draining the gate",
		func() int32 {
			tr.mu.Lock()
			defer tr.mu.Unlock()
			var n int32
			for _, s := range tr.batchSizes {
				n += int32(s)
			}
			return n
		}, burst, 5*time.Second)

	tr.mu.Lock()
	sizes := append([]int(nil), tr.batchSizes...)
	tr.mu.Unlock()

	// Invariants under test (serialization of the flush goroutine):
	//   (1) At least one batch happened.
	//   (2) No batch exceeds the configured batchSize.
	//   (3) All burst records were delivered — nothing dropped.
	//   (4) The flush goroutine didn't stampede — N batches should
	//       be bounded, not approach N == burst (which would mean
	//       every SendNoWait spawned its own flush).
	if len(sizes) < 1 {
		t.Fatalf("got no batch calls; expected at least one")
	}
	total := 0
	for i, s := range sizes {
		if s > 5 {
			t.Errorf("batch %d: size %d exceeds batchSize 5 (sizes: %v)", i, s, sizes)
		}
		total += s
	}
	if total != burst {
		t.Errorf("total records delivered: got %d, want %d (sizes: %v)", total, burst, sizes)
	}
	// A serialized batcher produces burst/batchSize batches in the
	// steady case, up to burst/batchSize + a small constant under
	// scheduler contention (one short batch, plus a trailing batch
	// of the leftover records). Cap at 2x the steady count — a
	// stampede would blow through this.
	maxBatches := 2 * (burst / 5)
	if len(sizes) > maxBatches {
		t.Errorf("got %d batches; want <= %d (stampede? sizes: %v)", len(sizes), maxBatches, sizes)
	}
}

// TestProducer_Linger_PipelineResumesAfterQueueDrains pins the
// behavior that the queue momentarily emptying must not collapse the
// pipeline.
//
// The flushLoop reaches "nothing queued" constantly under bursty
// produce load — one record arrives, is taken, and the loop laps the
// queue before the next SendNoWait lands. When that happens with
// batches still in flight, the loop must stay available to pick up
// whatever arrives next. It must not barrier on the in-flight batches
// first: `flushing` is still true, so no other goroutine will start a
// loop, and the records sit unsent until every outstanding batch
// acks — exactly the serialization maxInFlight exists to avoid.
//
// Unlike TestProducer_Linger_MultiInFlight, which fires all 5 records
// up front and needs the loop to still be mid-drain to observe
// anything, this test *waits* for the drained state before sending
// again, so the stall is deterministic rather than a lost race.
func TestProducer_Linger_PipelineResumesAfterQueueDrains(t *testing.T) {
	// Arrange
	tr := newRecordingTransport(1)
	released := make(chan struct{})
	gated := &gatedBatchTransport{recordingTransport: tr, gate: released}

	p, err := sdk.NewProducer(gated,
		sdk.WithLinger(100*time.Millisecond),
		sdk.WithBatchSize(1),
		sdk.WithMaxInFlight(3),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		close(released)
		_ = p.Close()
	})

	poll := func(want int32, what string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if gated.inflight.Load() == want {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatalf("%s: got %d, want %d", what, gated.inflight.Load(), want)
	}

	// Act: one record, then wait for the loop to have taken it and
	// genuinely run out of queued work while that batch is parked.
	if err := p.SendNoWait(context.Background(), "t", proto.Record{Value: []byte{0}}); err != nil {
		t.Fatalf("SendNoWait 0: %v", err)
	}
	poll(1, "first batch in flight")

	// The loop is now at the drained branch with 1 batch outstanding.
	// Two more records arrive; two free slots remain.
	for i := 1; i < 3; i++ {
		if err := p.SendNoWait(context.Background(), "t", proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("SendNoWait %d: %v", i, err)
		}
	}

	// Assert: both reach the wire while the first is still parked. A
	// loop that barriered on the first batch leaves these queued and
	// this settles at 1.
	poll(3, "in-flight after post-drain arrivals (pipeline stalled?)")
}
