package object_test

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/object"
)

func newTestBucket(t *testing.T, name string) (*object.Bucket, func()) {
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
	return bucket, func() {
		_ = bucket.Close()
		_ = b.Close()
	}
}

func TestObject_PutGet_SmallPayloadRoundTrip(t *testing.T) {
	// Arrange
	bucket, cleanup := newTestBucket(t, "small")
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	payload := []byte("hello object store")

	// Act
	info, err := bucket.Put(ctx, "greeting.txt", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	rc, err := bucket.Get(ctx, "greeting.txt")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}

	// Assert
	if !bytes.Equal(got, payload) {
		t.Errorf("Get bytes = %q, want %q", got, payload)
	}
	if info.Size != int64(len(payload)) {
		t.Errorf("ObjectInfo.Size = %d, want %d", info.Size, len(payload))
	}
	if info.Name != "greeting.txt" {
		t.Errorf("ObjectInfo.Name = %q, want greeting.txt", info.Name)
	}
}

func TestObject_PutGet_LargePayloadSpansManyChunks(t *testing.T) {
	// Arrange: put a payload many times the default chunk size to
	// force multi-chunk behavior; Get must stitch them back together
	// in order with no gaps.
	bucket, cleanup := newTestBucket(t, "big")
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 500 KiB of varied bytes so a truncated/reordered read would be visible.
	payload := make([]byte, 500*1024)
	for i := range payload {
		payload[i] = byte(i % 251)
	}

	// Act: force small chunks so a 500 KiB payload spans several.
	info, err := bucket.Put(ctx, "big.bin", bytes.NewReader(payload), object.WithChunkBytes(128*1024))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if info.ChunkCount < 4 {
		t.Fatalf("ChunkCount = %d, want >= 4 for a 500 KiB payload at 128 KiB chunks", info.ChunkCount)
	}

	rc, err := bucket.Get(ctx, "big.bin")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}

	// Assert
	if !bytes.Equal(got, payload) {
		t.Fatalf("Get bytes differ from Put bytes (len got=%d want=%d)", len(got), len(payload))
	}
}

func TestObject_Delete_HidesObjectFromGet(t *testing.T) {
	// Arrange
	bucket, cleanup := newTestBucket(t, "del")
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := bucket.Put(ctx, "doomed", bytes.NewReader([]byte("x"))); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Act
	if err := bucket.Delete(ctx, "doomed"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	_, err := bucket.Get(ctx, "doomed")

	// Assert
	if err == nil {
		t.Fatal("Get after Delete should error with ErrObjectNotFound")
	}
	if err != object.ErrObjectNotFound {
		t.Errorf("err = %v, want ErrObjectNotFound", err)
	}
}

func TestObject_Get_UnknownObjectReturnsNotFound(t *testing.T) {
	bucket, cleanup := newTestBucket(t, "missing")
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := bucket.Get(ctx, "no-such-thing")
	if err != object.ErrObjectNotFound {
		t.Errorf("err = %v, want ErrObjectNotFound", err)
	}
}
