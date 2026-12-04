package object_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/object"
)

func newBucketForWatch(t *testing.T, name string) (*object.Bucket, *embed.Broker, func()) {
	t.Helper()
	b := embed.NewMemory()
	m := object.New(b.Transport())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bucket, err := m.CreateBucket(ctx, name)
	if err != nil {
		_ = b.Close()
		t.Fatalf("CreateBucket: %v", err)
	}
	return bucket, b, func() {
		_ = bucket.Close()
		_ = b.Close()
	}
}

func TestObject_Watch_EmitsPutAfterWatchStarts(t *testing.T) {
	// Arrange
	bucket, _, cleanup := newBucketForWatch(t, "live")
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w, err := bucket.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()

	// Act
	payload := []byte("hello watcher")
	info, err := bucket.Put(ctx, "greeting.txt", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Assert
	select {
	case upd, ok := <-w.Updates():
		if !ok {
			t.Fatal("Updates channel closed early")
		}
		if upd.Op != object.OpPut {
			t.Errorf("Op = %v, want OpPut", upd.Op)
		}
		if upd.Name != "greeting.txt" {
			t.Errorf("Name = %q, want greeting.txt", upd.Name)
		}
		if upd.Info.Size != int64(len(payload)) {
			t.Errorf("Info.Size = %d, want %d", upd.Info.Size, len(payload))
		}
		if upd.Revision != info.Revision {
			t.Errorf("Revision = %d, want %d", upd.Revision, info.Revision)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Put update")
	}
}

func TestObject_Watch_EmitsDeleteAsTombstoneUpdate(t *testing.T) {
	// Arrange
	bucket, _, cleanup := newBucketForWatch(t, "live")
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := bucket.Put(ctx, "doomed", bytes.NewReader([]byte("x"))); err != nil {
		t.Fatalf("seed Put: %v", err)
	}
	w, err := bucket.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()

	// Act
	if err := bucket.Delete(ctx, "doomed"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	// Assert
	select {
	case upd, ok := <-w.Updates():
		if !ok {
			t.Fatal("Updates channel closed early")
		}
		if upd.Op != object.OpDelete {
			t.Errorf("Op = %v, want OpDelete", upd.Op)
		}
		if upd.Name != "doomed" {
			t.Errorf("Name = %q, want doomed", upd.Name)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Delete update")
	}
}

func TestObject_Watch_DoesNotEmitPerChunk(t *testing.T) {
	// Arrange: a multi-chunk Put produces N chunk records + 1 meta.
	// Watch MUST emit exactly one Update (for the meta), not N+1.
	bucket, _, cleanup := newBucketForWatch(t, "multi")
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	w, err := bucket.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()

	// 500 KiB at 128 KiB chunks = 4 chunks + 1 meta record.
	payload := make([]byte, 500*1024)
	for i := range payload {
		payload[i] = byte(i % 251)
	}

	// Act
	info, err := bucket.Put(ctx, "big.bin", bytes.NewReader(payload), object.WithChunkBytes(128*1024))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if info.ChunkCount < 2 {
		t.Fatalf("ChunkCount = %d, want >= 2 to exercise the test", info.ChunkCount)
	}

	// Assert: exactly one Update event, and it describes the object
	// — not any individual chunk.
	select {
	case upd, ok := <-w.Updates():
		if !ok {
			t.Fatal("Updates channel closed early")
		}
		if upd.Op != object.OpPut {
			t.Errorf("first update Op = %v, want OpPut", upd.Op)
		}
		if upd.Name != "big.bin" {
			t.Errorf("first update Name = %q, want big.bin", upd.Name)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for the single Put update")
	}

	// Grace window: assert no additional Update arrives for the chunks.
	select {
	case upd, ok := <-w.Updates():
		if ok {
			t.Errorf("unexpected additional Update after the meta: %+v", upd)
		}
	case <-time.After(300 * time.Millisecond):
		// expected: silent
	}
}

func TestObject_Watch_DoesNotReplayPreWatchHistory(t *testing.T) {
	// Arrange
	bucket, _, cleanup := newBucketForWatch(t, "hist")
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := bucket.Put(ctx, "pre", bytes.NewReader([]byte("v"))); err != nil {
		t.Fatalf("pre Put: %v", err)
	}
	w, err := bucket.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()

	// Act
	if _, err := bucket.Put(ctx, "post", bytes.NewReader([]byte("v"))); err != nil {
		t.Fatalf("post Put: %v", err)
	}

	// Assert: first update is "post", pre-watch "pre" is not replayed.
	select {
	case upd, ok := <-w.Updates():
		if !ok {
			t.Fatal("Updates channel closed early")
		}
		if upd.Name != "post" {
			t.Errorf("first update Name = %q, want post (history replay bug)", upd.Name)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for post update")
	}
}

func TestObject_Watch_CloseStopsDeliveryAndClosesChannel(t *testing.T) {
	// Arrange
	bucket, _, cleanup := newBucketForWatch(t, "shut")
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w, err := bucket.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	// Act
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Assert
	select {
	case _, ok := <-w.Updates():
		if ok {
			t.Error("Updates emitted after Close")
		}
	case <-time.After(1 * time.Second):
		t.Fatal("Updates did not close after Watcher.Close")
	}
}

func TestObject_Watch_OnClosedBucketReturnsError(t *testing.T) {
	// Arrange
	bucket, _, cleanup := newBucketForWatch(t, "dead")
	_ = cleanup // drive the teardown ourselves
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := bucket.Close(); err != nil {
		t.Fatalf("Close bucket: %v", err)
	}

	// Act
	_, err := bucket.Watch(ctx)

	// Assert
	if err == nil {
		t.Fatal("Watch on closed bucket should error")
	}
	if !errors.Is(err, object.ErrBucketClosed) {
		t.Errorf("err = %v, want ErrBucketClosed", err)
	}
}
