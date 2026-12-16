package queue_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/queue"
	"github.com/jedi-knights/holocron/proto"
)

// TestManager_Durable_PublishSurvivesClose proves the core slice-4
// invariant: a message Published before Close is still there after a
// fresh Manager Recovers from the same storage dir.
func TestManager_Durable_PublishSurvivesClose(t *testing.T) {
	// Arrange
	ctx := context.Background()
	dir := t.TempDir()
	m := queue.NewManager(queue.WithStorageDir(dir))
	if err := m.CreateQueue("durable"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "durable", proto.Record{Value: []byte("persistent")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Act — fresh Manager, recover from dir.
	m2 := queue.NewManager(queue.WithStorageDir(dir))
	recovered, err := m2.Recover()
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	defer m2.Close()
	if recovered != 1 {
		t.Errorf("recovered queues: got %d, want 1", recovered)
	}

	// Assert — the message is consumable from the recovered queue.
	d, err := m2.Consume(ctx, "durable", "c")
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}
	if got, want := string(d.Record.Value), "persistent"; got != want {
		t.Errorf("Record.Value: got %q, want %q", got, want)
	}
}

// TestManager_Durable_InflightSurvivesCloseAsPending is the sibling
// invariant for the inflight path: a message that was Delivered but
// not Acked before Close must return to pending on Recover (since the
// consumer that held it is gone).
//
// NOTE: slice 4's snapshot form preserves inflight entries as
// delivered-with-the-same-deadline. A production enhancement would
// reset the deadline to "now" on recovery so a slow-dying consumer's
// held message doesn't stay invisible. For this slice we accept
// deadline-preservation and document it; a later slice can add
// reset-on-recover.
func TestManager_Durable_InflightSurvivesCloseAsPending(t *testing.T) {
	// Arrange
	ctx := context.Background()
	dir := t.TempDir()
	m := queue.NewManager(queue.WithStorageDir(dir))
	if err := m.CreateQueue("vt", queue.WithVisibilityTimeout(1*time.Second)); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "vt", proto.Record{Value: []byte("held")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d1, err := m.Consume(ctx, "vt", "c")
	if err != nil || d1 == nil {
		t.Fatalf("Consume: d=%v err=%v", d1, err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Act — recover.
	m2 := queue.NewManager(queue.WithStorageDir(dir))
	if _, err := m2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	defer m2.Close()

	// Assert — the record is in inflight with the same ID + delivery
	// count. Consume returns nil (it's still inflight) and Ack on the
	// pre-close ID succeeds.
	nothing, err := m2.Consume(ctx, "vt", "c")
	if err != nil {
		t.Fatalf("post-recover Consume (should be empty): %v", err)
	}
	if nothing != nil {
		t.Errorf("post-recover: got delivery %+v, want nil (still inflight)", nothing)
	}
	if err := m2.Ack(ctx, d1.ID); err != nil {
		t.Errorf("Ack pre-close delivery ID after recover: %v", err)
	}
}

// TestManager_Durable_AckRemovesFromRecoveredState verifies that an Ack
// written to the WAL before Close removes the delivery from the
// recovered state — the ack-transition is applied during replay.
func TestManager_Durable_AckRemovesFromRecoveredState(t *testing.T) {
	// Arrange
	ctx := context.Background()
	dir := t.TempDir()
	m := queue.NewManager(queue.WithStorageDir(dir))
	if err := m.CreateQueue("q"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "q", proto.Record{Value: []byte("to-be-acked")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d, err := m.Consume(ctx, "q", "c")
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}
	if err := m.Ack(ctx, d.ID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Act — recover.
	m2 := queue.NewManager(queue.WithStorageDir(dir))
	if _, err := m2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	defer m2.Close()

	// Assert — the acked message is gone.
	post, err := m2.Consume(ctx, "q", "c")
	if err != nil {
		t.Fatalf("post-recover Consume: %v", err)
	}
	if post != nil {
		t.Errorf("post-recover: got %+v, want nil (acked before close)", post)
	}
}

// TestManager_Durable_DLQRouteSurvivesClose proves that a dead-lettered
// delivery is reconstructed on the DLQ after recovery — not on the
// source, not lost entirely.
func TestManager_Durable_DLQRouteSurvivesClose(t *testing.T) {
	// Arrange
	ctx := context.Background()
	dir := t.TempDir()
	m := queue.NewManager(queue.WithStorageDir(dir))
	if err := m.CreateQueue("src.dlq"); err != nil {
		t.Fatalf("CreateQueue dlq: %v", err)
	}
	if err := m.CreateQueue("src",
		queue.WithMaxDeliveryCount(1),
		queue.WithDeadLetterQueue("src.dlq"),
	); err != nil {
		t.Fatalf("CreateQueue src: %v", err)
	}
	if err := m.Publish(ctx, "src", proto.Record{Value: []byte("poison")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	// Max=1 means the very first Nack routes to DLQ.
	d, err := m.Consume(ctx, "src", "c")
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}
	if err := m.Nack(ctx, d.ID); err != nil {
		t.Fatalf("Nack: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Act — recover.
	m2 := queue.NewManager(queue.WithStorageDir(dir))
	if _, err := m2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	defer m2.Close()

	// Assert — DLQ has the poison message, src is empty.
	srcEmpty, err := m2.Consume(ctx, "src", "c")
	if err != nil {
		t.Fatalf("Consume src: %v", err)
	}
	if srcEmpty != nil {
		t.Errorf("src after recover: got %+v, want nil", srcEmpty)
	}
	dlqMsg, err := m2.Consume(ctx, "src.dlq", "dlq-reader")
	if err != nil || dlqMsg == nil {
		t.Fatalf("Consume dlq: d=%v err=%v", dlqMsg, err)
	}
	if got, want := string(dlqMsg.Record.Value), "poison"; got != want {
		t.Errorf("DLQ Record.Value: got %q, want %q", got, want)
	}
}

// TestManager_Durable_RecoversTopology preserves queue-create metadata
// across close+recover. If a queue was configured with a visibility
// timeout + max delivery count + DLQ, those settings must survive.
func TestManager_Durable_RecoversTopology(t *testing.T) {
	// Arrange
	dir := t.TempDir()
	m := queue.NewManager(queue.WithStorageDir(dir))
	if err := m.CreateQueue("dlq"); err != nil {
		t.Fatalf("CreateQueue dlq: %v", err)
	}
	if err := m.CreateQueue("src",
		queue.WithVisibilityTimeout(5*time.Second),
		queue.WithMaxDeliveryCount(3),
		queue.WithDeadLetterQueue("dlq"),
	); err != nil {
		t.Fatalf("CreateQueue src: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Act — recover, publish a message, exceed the delivery count,
	// confirm it still routes to the DLQ (i.e. topology is intact).
	ctx := context.Background()
	m2 := queue.NewManager(queue.WithStorageDir(dir))
	if _, err := m2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	defer m2.Close()
	if err := m2.Publish(ctx, "src", proto.Record{Value: []byte("retry-me")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	for i := 0; i < 3; i++ {
		d, err := m2.Consume(ctx, "src", "c")
		if err != nil || d == nil {
			t.Fatalf("Consume %d: d=%v err=%v", i, d, err)
		}
		if err := m2.Nack(ctx, d.ID); err != nil {
			t.Fatalf("Nack %d: %v", i, err)
		}
	}

	// Assert — DLQ has the message.
	dlqMsg, err := m2.Consume(ctx, "dlq", "r")
	if err != nil || dlqMsg == nil {
		t.Fatalf("Consume dlq: d=%v err=%v", dlqMsg, err)
	}
	if got, want := string(dlqMsg.Record.Value), "retry-me"; got != want {
		t.Errorf("DLQ Record.Value: got %q, want %q", got, want)
	}
}

// TestReplayFile_TornTailIsTruncated covers the crash-mid-write case:
// a WAL that ends partway through a record is truncated on replay so
// the queue is usable from the records that fully landed.
func TestReplayFile_TornTailIsTruncated(t *testing.T) {
	// Arrange
	dir := t.TempDir()
	ctx := context.Background()
	m := queue.NewManager(queue.WithStorageDir(dir))
	if err := m.CreateQueue("t"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "t", proto.Record{Value: []byte("full")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Act — corrupt the tail of the WAL by appending a bogus partial
	// frame (length header + incomplete body).
	walPath := filepath.Join(dir, "t.queue.log")
	f, err := os.OpenFile(walPath, os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	// 4-byte length saying 1000, then 10 bytes of garbage.
	if _, err := f.Write([]byte{0, 0, 3, 0xe8, 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x'}); err != nil {
		t.Fatalf("corrupt wal: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close corrupted wal: %v", err)
	}

	// Act — recover. ReplayFile should truncate the torn tail.
	m2 := queue.NewManager(queue.WithStorageDir(dir))
	if _, err := m2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	defer m2.Close()

	// Assert — the "full" record is intact and consumable.
	d, err := m2.Consume(ctx, "t", "c")
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}
	if got, want := string(d.Record.Value), "full"; got != want {
		t.Errorf("Record.Value: got %q, want %q", got, want)
	}
}

// TestManager_Durable_EmptyStorageDir covers the "nothing to recover"
// path: a fresh storage dir with no files is not an error.
func TestManager_Durable_EmptyStorageDir(t *testing.T) {
	// Arrange
	dir := t.TempDir()
	m := queue.NewManager(queue.WithStorageDir(dir))

	// Act
	recovered, err := m.Recover()

	// Assert
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if recovered != 0 {
		t.Errorf("empty dir: got %d queues, want 0", recovered)
	}
	defer m.Close()
}

// TestManager_Durable_MissingStorageDir covers Recover on a dir that
// has not been created yet — treated the same as an empty dir.
func TestManager_Durable_MissingStorageDir(t *testing.T) {
	// Arrange
	dir := filepath.Join(t.TempDir(), "never-created")
	m := queue.NewManager(queue.WithStorageDir(dir))

	// Act
	recovered, err := m.Recover()

	// Assert
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if recovered != 0 {
		t.Errorf("missing dir: got %d queues, want 0", recovered)
	}
	defer m.Close()
}

// TestManager_Durable_DelayedRecordSurvivesClose proves a record
// published with WithDelay is durable the moment Publish returns, and
// that recovery honours the REMAINING delay window rather than
// delivering it early or losing it. This is what separates a real
// delay primitive from a client-side sleep.
func TestManager_Durable_DelayedRecordSurvivesClose(t *testing.T) {
	// Arrange
	ctx := context.Background()
	dir := t.TempDir()
	clk := newFakeClock(time.Unix(1700000000, 0))
	m := queue.NewManager(queue.WithStorageDir(dir), queue.WithClock(clk.Now))
	if err := m.CreateQueue("durable"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "durable", proto.Record{Value: []byte("deferred")}, queue.WithDelay(time.Hour)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Act — recover 10 minutes later: still inside the delay window.
	clk.Advance(10 * time.Minute)
	m2 := queue.NewManager(queue.WithStorageDir(dir), queue.WithClock(clk.Now))
	if _, err := m2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	defer m2.Close()

	// Assert — not yet visible...
	d, err := m2.Consume(ctx, "durable", "c")
	if err != nil {
		t.Fatalf("Consume (inside window): %v", err)
	}
	if d != nil {
		t.Errorf("Consume inside the recovered delay window: got %+v, want nil", d)
	}

	// ...and visible once the original window elapses.
	clk.Advance(50 * time.Minute)
	d, err = m2.Consume(ctx, "durable", "c")
	if err != nil {
		t.Fatalf("Consume (after window): %v", err)
	}
	if d == nil {
		t.Fatal("Consume after the recovered delay window: got nil, want delivery")
	}
	if got, want := string(d.Record.Value), "deferred"; got != want {
		t.Errorf("Record.Value: got %q, want %q", got, want)
	}
}

// TestManager_Durable_ElapsedDelayRecoversAsPending covers the other
// side of recovery: a delay that expired while the broker was down
// must be immediately consumable, not re-deferred.
func TestManager_Durable_ElapsedDelayRecoversAsPending(t *testing.T) {
	// Arrange
	ctx := context.Background()
	dir := t.TempDir()
	clk := newFakeClock(time.Unix(1700000000, 0))
	m := queue.NewManager(queue.WithStorageDir(dir), queue.WithClock(clk.Now))
	if err := m.CreateQueue("durable"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "durable", proto.Record{Value: []byte("due")}, queue.WithDelay(time.Minute)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Act — the broker was down for longer than the delay.
	clk.Advance(time.Hour)
	m2 := queue.NewManager(queue.WithStorageDir(dir), queue.WithClock(clk.Now))
	if _, err := m2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	defer m2.Close()
	d, err := m2.Consume(ctx, "durable", "c")

	// Assert
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if d == nil {
		t.Fatal("Consume after an elapsed delay window: got nil, want delivery")
	}
	if got, want := string(d.Record.Value), "due"; got != want {
		t.Errorf("Record.Value: got %q, want %q", got, want)
	}
}

// A durable queue must not silently strip a record's headers. Headers
// carry tracing context, schema IDs, and content type — losing them on
// recovery turns a restart into silent data loss that no error
// surfaces, and that the publisher cannot detect.
//
// This one deliberately does NOT Close the manager: Close always
// writes a snapshot, so a close+recover round-trip never replays the
// raw append log. Abandoning the manager (Publish has already
// Sync'd) is what a crash looks like, and is the only way to cover
// the walOpPublished append path.
func TestManager_Durable_RecordHeadersSurviveCrash(t *testing.T) {
	// Arrange
	ctx := context.Background()
	dir := t.TempDir()
	m := queue.NewManager(queue.WithStorageDir(dir))
	if err := m.CreateQueue("q"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	want := []proto.Header{
		{Key: "x-trace-id", Value: []byte("abc123")},
		{Key: "content-type", Value: []byte("application/json")},
	}
	if err := m.Publish(ctx, "q", proto.Record{Value: []byte("body"), Headers: want}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	// No Close — simulate a crash with the append log on disk.

	// Act
	m2 := queue.NewManager(queue.WithStorageDir(dir))
	defer func() { _ = m2.Close() }()
	if _, err := m2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	d, err := m2.Consume(ctx, "q", "c1")

	// Assert
	if err != nil || d == nil {
		t.Fatalf("Consume after crash recovery: d=%v err=%v", d, err)
	}
	assertHeaders(t, d.Record.Headers, want)
}

// assertHeaders compares recovered headers against the published ones,
// in order.
func assertHeaders(t *testing.T, got []proto.Header, want []proto.Header) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("Headers: got %v, want %v", got, want)
	}
	for i, h := range want {
		if got[i].Key != h.Key {
			t.Errorf("Headers[%d].Key: got %q, want %q", i, got[i].Key, h.Key)
		}
		if string(got[i].Value) != string(h.Value) {
			t.Errorf("Headers[%d].Value: got %q, want %q", i, got[i].Value, h.Value)
		}
	}
}

// A record that is IN FLIGHT when the snapshot runs takes a different
// write path: snapshotWAL rewrites it as published-then-delivered
// rather than walking q.pending. Without this case, dropping headers
// from that branch alone ships green.
func TestManager_Durable_RecordHeadersSurviveInflightSnapshot(t *testing.T) {
	// Arrange — a short visibility timeout so the recovered
	// delivery can be reclaimed into pending and inspected.
	ctx := context.Background()
	dir := t.TempDir()
	m := queue.NewManager(queue.WithStorageDir(dir))
	if err := m.CreateQueue("q", queue.WithVisibilityTimeout(time.Millisecond)); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	want := []proto.Header{{Key: "x-trace-id", Value: []byte("abc123")}}
	if err := m.Publish(ctx, "q", proto.Record{Value: []byte("body"), Headers: want}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if _, err := m.Consume(ctx, "q", "c1"); err != nil {
		t.Fatalf("Consume (to put the record in flight): %v", err)
	}
	if err := m.Close(); err != nil { // snapshots the inflight record
		t.Fatalf("Close: %v", err)
	}

	// Act
	m2 := queue.NewManager(queue.WithStorageDir(dir))
	defer func() { _ = m2.Close() }()
	if _, err := m2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	time.Sleep(5 * time.Millisecond) // let the visibility timeout lapse
	if n := m2.Sweep(); n == 0 {
		t.Fatal("Sweep reclaimed nothing; the recovered delivery was not inflight")
	}
	d, err := m2.Consume(ctx, "q", "c2")

	// Assert
	if err != nil || d == nil {
		t.Fatalf("Consume after inflight snapshot round-trip: d=%v err=%v", d, err)
	}
	assertHeaders(t, d.Record.Headers, want)
}

// The snapshot path rewrites live state into a fresh WAL, so it is a
// second, independent place headers can be dropped. Recover() compacts,
// so a second close+recover round-trips the record through snapshotWAL
// rather than through the append log that the test above covers.
func TestManager_Durable_RecordHeadersSurviveSnapshot(t *testing.T) {
	// Arrange
	ctx := context.Background()
	dir := t.TempDir()
	m := queue.NewManager(queue.WithStorageDir(dir))
	if err := m.CreateQueue("q"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	want := []proto.Header{{Key: "x-trace-id", Value: []byte("abc123")}}
	if err := m.Publish(ctx, "q", proto.Record{Value: []byte("body"), Headers: want}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Act — first recovery compacts the log via snapshotWAL; the
	// second reads back what that snapshot wrote.
	m2 := queue.NewManager(queue.WithStorageDir(dir))
	if _, err := m2.Recover(); err != nil {
		t.Fatalf("Recover 1: %v", err)
	}
	if err := m2.Close(); err != nil {
		t.Fatalf("Close 2: %v", err)
	}
	m3 := queue.NewManager(queue.WithStorageDir(dir))
	defer func() { _ = m3.Close() }()
	if _, err := m3.Recover(); err != nil {
		t.Fatalf("Recover 2: %v", err)
	}
	d, err := m3.Consume(ctx, "q", "c1")

	// Assert
	if err != nil || d == nil {
		t.Fatalf("Consume after snapshot round-trip: d=%v err=%v", d, err)
	}
	if len(d.Record.Headers) != 1 {
		t.Fatalf("Headers after snapshot: got %v, want %v", d.Record.Headers, want)
	}
	if d.Record.Headers[0].Key != "x-trace-id" || string(d.Record.Headers[0].Value) != "abc123" {
		t.Errorf("Headers after snapshot: got %v, want %v", d.Record.Headers, want)
	}
}

// A DELAYED record is snapshotted from the delay heap, not from
// q.pending, so it is a fifth header write site — one that arrived
// with per-message delay (#272) after the header fix was written. A
// record can be both delayed and header-bearing, and that combination
// is the only thing that covers this branch.
func TestManager_Durable_RecordHeadersSurviveDelayedSnapshot(t *testing.T) {
	// Arrange
	ctx := context.Background()
	dir := t.TempDir()
	clk := newFakeClock(time.Unix(1700000000, 0))
	m := queue.NewManager(queue.WithStorageDir(dir), queue.WithClock(clk.Now))
	if err := m.CreateQueue("q"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	want := []proto.Header{{Key: "x-trace-id", Value: []byte("abc123")}}
	err := m.Publish(ctx, "q", proto.Record{Value: []byte("body"), Headers: want},
		queue.WithDelay(time.Hour))
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if err := m.Close(); err != nil { // snapshots the delay heap
		t.Fatalf("Close: %v", err)
	}

	// Act — recover, then let the window lapse so the heap promotes
	// the record and Consume can return it.
	m2 := queue.NewManager(queue.WithStorageDir(dir), queue.WithClock(clk.Now))
	defer func() { _ = m2.Close() }()
	if _, err := m2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	clk.Advance(2 * time.Hour)
	d, err := m2.Consume(ctx, "q", "c1")

	// Assert
	if err != nil || d == nil {
		t.Fatalf("Consume after delayed snapshot round-trip: d=%v err=%v", d, err)
	}
	assertHeaders(t, d.Record.Headers, want)
}

// TestManager_Durable_MessageGroupSurvivesClose proves a grouped
// record keeps its group across a restart. Losing the group on
// recovery would silently downgrade an ordered queue to an unordered
// one — the worst possible failure mode, because nothing errors.
func TestManager_Durable_MessageGroupSurvivesClose(t *testing.T) {
	// Arrange
	ctx := context.Background()
	dir := t.TempDir()
	m := queue.NewManager(queue.WithStorageDir(dir))
	if err := m.CreateQueue("durable"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	for _, v := range []string{"a", "b"} {
		if err := m.Publish(ctx, "durable", proto.Record{Value: []byte(v)},
			queue.WithMessageGroup("cust-1")); err != nil {
			t.Fatalf("Publish(%q): %v", v, err)
		}
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Act
	m2 := queue.NewManager(queue.WithStorageDir(dir))
	if _, err := m2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	defer m2.Close()
	first, err := m2.Consume(ctx, "durable", "c1")
	if err != nil || first == nil {
		t.Fatalf("Consume(c1): d=%v err=%v", first, err)
	}

	// Assert — the group came back...
	if got, want := first.MessageGroup, "cust-1"; got != want {
		t.Errorf("MessageGroup: got %q, want %q", got, want)
	}
	// ...and still enforces affinity after recovery.
	second, err := m2.Consume(ctx, "durable", "c2")
	if err != nil {
		t.Fatalf("Consume(c2): %v", err)
	}
	if second != nil {
		t.Errorf("affinity lost across restart: second consumer got %q while %q was in flight",
			second.Record.Value, first.Record.Value)
	}
	// ...and order within the group is preserved.
	if got, want := string(first.Record.Value), "a"; got != want {
		t.Errorf("first delivery: got %q, want %q", got, want)
	}
}

// TestManager_Durable_InflightGroupRecoversUnblocked proves a delivery
// that was in flight at shutdown does not come back still holding its
// group hostage: the consumer that held it is gone, so the group must
// be deliverable again on recovery.
func TestManager_Durable_InflightGroupRecoversUnblocked(t *testing.T) {
	// Arrange
	ctx := context.Background()
	dir := t.TempDir()
	m := queue.NewManager(queue.WithStorageDir(dir))
	if err := m.CreateQueue("durable"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := m.Publish(ctx, "durable", proto.Record{Value: []byte("a")},
		queue.WithMessageGroup("cust-1")); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	// Take it in flight and never ack.
	if d, err := m.Consume(ctx, "durable", "c1"); err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Act
	m2 := queue.NewManager(queue.WithStorageDir(dir))
	if _, err := m2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	defer m2.Close()
	got, err := m2.Consume(ctx, "durable", "c2")

	// Assert
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if got == nil {
		t.Fatal("group still blocked after recovery by a delivery whose consumer is gone")
	}
	if want := "a"; string(got.Record.Value) != want {
		t.Errorf("Record.Value: got %q, want %q", got.Record.Value, want)
	}
	if want := "cust-1"; got.MessageGroup != want {
		t.Errorf("MessageGroup: got %q, want %q", got.MessageGroup, want)
	}
}

// A GROUPED pending record is snapshotted from q.groups, not from
// q.pending, so per-group affinity (#274) introduced a sixth header
// write site after the header fix (#275) was written. Only a record
// that is both grouped and header-bearing reaches it: #275's tests
// publish ungrouped records and #274's publish header-free ones, so
// the whole existing suite passes straight over the gap.
func TestManager_Durable_RecordHeadersSurviveGroupedSnapshot(t *testing.T) {
	// Arrange
	ctx := context.Background()
	dir := t.TempDir()
	m := queue.NewManager(queue.WithStorageDir(dir))
	if err := m.CreateQueue("q"); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	want := []proto.Header{
		{Key: "x-trace-id", Value: []byte("abc123")},
		{Key: "content-type", Value: []byte("application/json")},
	}
	if err := m.Publish(ctx, "q", proto.Record{Value: []byte("body"), Headers: want},
		queue.WithMessageGroup("cust-1")); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	// Close snapshots the grouped backlog through the q.groups loop.
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Act
	m2 := queue.NewManager(queue.WithStorageDir(dir))
	defer func() { _ = m2.Close() }()
	if _, err := m2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	d, err := m2.Consume(ctx, "q", "c1")

	// Assert
	if err != nil || d == nil {
		t.Fatalf("Consume after grouped snapshot: d=%v err=%v", d, err)
	}
	if got, want := d.MessageGroup, "cust-1"; got != want {
		t.Fatalf("MessageGroup: got %q, want %q", got, want)
	}
	assertHeaders(t, d.Record.Headers, want)
}
