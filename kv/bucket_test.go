package kv_test

import (
	"context"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/kv"
)

func newTestManager(t *testing.T) (*kv.Manager, func()) {
	t.Helper()
	b := embed.NewMemory()
	m := kv.New(b.Transport())
	return m, func() { _ = b.Close() }
}

func TestKV_PutGet_RoundTripsLatestValue(t *testing.T) {
	// Arrange
	m, cleanup := newTestManager(t)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bucket, err := m.CreateBucket(ctx, "config")
	if err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	defer bucket.Close()

	// Act: two writes to the same key; Get must return the second.
	if _, err := bucket.Put(ctx, "greeting", []byte("hello")); err != nil {
		t.Fatalf("Put v1: %v", err)
	}
	rev2, err := bucket.Put(ctx, "greeting", []byte("hola"))
	if err != nil {
		t.Fatalf("Put v2: %v", err)
	}

	value, rev, found, err := bucket.Get(ctx, "greeting")

	// Assert
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !found {
		t.Fatal("Get: not found, want hola")
	}
	if string(value) != "hola" {
		t.Errorf("Get value = %q, want %q", value, "hola")
	}
	if rev != rev2 {
		t.Errorf("Get revision = %d, want %d", rev, rev2)
	}
}

func TestKV_Delete_HidesKeyFromGet(t *testing.T) {
	// Arrange
	m, cleanup := newTestManager(t)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bucket, _ := m.CreateBucket(ctx, "session")
	defer bucket.Close()
	if _, err := bucket.Put(ctx, "u-42", []byte("alice")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Act
	if _, err := bucket.Delete(ctx, "u-42"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	_, _, found, err := bucket.Get(ctx, "u-42")

	// Assert
	if err != nil {
		t.Fatalf("Get after Delete: %v", err)
	}
	if found {
		t.Error("Get after Delete: key still visible")
	}
}

func TestKV_Get_MaterializesFromExistingTopic(t *testing.T) {
	// Arrange: writer handle Puts, closes, reader handle opens and Gets
	// without ever doing its own Put. Materialization has to catch up
	// from offset 0 for the reader to see the writer's keys.
	b := embed.NewMemory()
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	writer := kv.New(b.Transport())
	wb, err := writer.CreateBucket(ctx, "shared")
	if err != nil {
		t.Fatalf("writer CreateBucket: %v", err)
	}
	if _, err := wb.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("writer Put: %v", err)
	}
	if err := wb.Close(); err != nil {
		t.Fatalf("writer Close: %v", err)
	}

	// Act: reader doesn't write; must see k from materialization.
	reader := kv.New(b.Transport())
	rb, err := reader.OpenBucket(ctx, "shared")
	if err != nil {
		t.Fatalf("reader OpenBucket: %v", err)
	}
	defer rb.Close()
	value, _, found, err := rb.Get(ctx, "k")

	// Assert
	if err != nil {
		t.Fatalf("reader Get: %v", err)
	}
	if !found {
		t.Fatal("reader Get: did not materialize writer's key")
	}
	if string(value) != "v" {
		t.Errorf("reader Get value = %q, want v", value)
	}
}

func TestKV_CreateBucket_IsIdempotent(t *testing.T) {
	// Arrange
	m, cleanup := newTestManager(t)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first, err := m.CreateBucket(ctx, "idem")
	if err != nil {
		t.Fatalf("first CreateBucket: %v", err)
	}
	defer first.Close()

	// Act
	second, err := m.CreateBucket(ctx, "idem")

	// Assert
	if err != nil {
		t.Fatalf("second CreateBucket should be idempotent, got %v", err)
	}
	defer second.Close()
}
