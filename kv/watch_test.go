package kv_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/kv"
)

func TestKV_Watch_EmitsPutAfterWatchStarts(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m := kv.New(b.Transport())
	bucket, err := m.CreateBucket(ctx, "live")
	if err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	defer bucket.Close()

	// Act
	w, err := bucket.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()
	rev, err := bucket.Put(ctx, "k", []byte("v1"))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Assert
	select {
	case upd, ok := <-w.Updates():
		if !ok {
			t.Fatal("Updates channel closed early")
		}
		if upd.Op != kv.OpPut {
			t.Errorf("Op = %v, want OpPut", upd.Op)
		}
		if upd.Key != "k" {
			t.Errorf("Key = %q, want %q", upd.Key, "k")
		}
		if string(upd.Value) != "v1" {
			t.Errorf("Value = %q, want %q", upd.Value, "v1")
		}
		if upd.Revision != rev {
			t.Errorf("Revision = %d, want %d", upd.Revision, rev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Put update")
	}
}

func TestKV_Watch_EmitsDeleteAsNilValueUpdate(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bucket, err := kv.New(b.Transport()).CreateBucket(ctx, "live")
	if err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	defer bucket.Close()
	if _, err := bucket.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("seed Put: %v", err)
	}
	w, err := bucket.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()

	// Act
	rev, err := bucket.Delete(ctx, "k")
	if err != nil {
		t.Fatalf("Delete: %v", err)
	}

	// Assert
	select {
	case upd, ok := <-w.Updates():
		if !ok {
			t.Fatal("Updates channel closed early")
		}
		if upd.Op != kv.OpDelete {
			t.Errorf("Op = %v, want OpDelete", upd.Op)
		}
		if upd.Key != "k" {
			t.Errorf("Key = %q, want %q", upd.Key, "k")
		}
		if upd.Value != nil {
			t.Errorf("Value = %v, want nil", upd.Value)
		}
		if upd.Revision != rev {
			t.Errorf("Revision = %d, want %d", upd.Revision, rev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Delete update")
	}
}

func TestKV_Watch_DoesNotReplayPreWatchHistory(t *testing.T) {
	// Arrange: Put before Watch — must NOT surface on the watcher.
	b := embed.NewMemory()
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bucket, err := kv.New(b.Transport()).CreateBucket(ctx, "live")
	if err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	defer bucket.Close()
	if _, err := bucket.Put(ctx, "pre", []byte("v")); err != nil {
		t.Fatalf("pre Put: %v", err)
	}
	w, err := bucket.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()

	// Act: produce something post-Watch so the watcher has a
	// positive-evidence event that confirms it's live.
	if _, err := bucket.Put(ctx, "post", []byte("v")); err != nil {
		t.Fatalf("post Put: %v", err)
	}

	// Assert: first update is "post", not "pre".
	select {
	case upd, ok := <-w.Updates():
		if !ok {
			t.Fatal("Updates channel closed early")
		}
		if upd.Key != "post" {
			t.Errorf("first update key = %q, want %q (history replay bug)", upd.Key, "post")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for post update")
	}

	// And no further updates in a short grace window.
	select {
	case upd, ok := <-w.Updates():
		if ok {
			t.Errorf("unexpected second update: %+v", upd)
		}
	case <-time.After(200 * time.Millisecond):
		// expected: no more updates
	}
}

func TestKV_Watch_AppliesUpdateToCacheBeforeEmit(t *testing.T) {
	// Arrange: a Watch on one Bucket observes writes made through
	// another Bucket handle on the same broker. The watcher's bucket
	// must have the new value in its cache by the time the Update is
	// received — proves the "apply before emit" contract.
	b := embed.NewMemory()
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	observer, err := kv.New(b.Transport()).CreateBucket(ctx, "coop")
	if err != nil {
		t.Fatalf("observer bucket: %v", err)
	}
	defer observer.Close()
	w, err := observer.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()

	writer, err := kv.New(b.Transport()).OpenBucket(ctx, "coop")
	if err != nil {
		t.Fatalf("writer bucket: %v", err)
	}
	defer writer.Close()

	// Act
	if _, err := writer.Put(ctx, "shared", []byte("live")); err != nil {
		t.Fatalf("writer Put: %v", err)
	}

	select {
	case <-w.Updates():
		// received — now the observer's cache must reflect the write
	case <-time.After(2 * time.Second):
		t.Fatal("timed out")
	}

	// Assert
	v, _, found, err := observer.Get(ctx, "shared")
	if err != nil {
		t.Fatalf("observer Get: %v", err)
	}
	if !found {
		t.Fatal("observer did not apply watched update to cache")
	}
	if string(v) != "live" {
		t.Errorf("observer cache value = %q, want %q", v, "live")
	}
}

func TestKV_Watch_CloseStopsDeliveryAndClosesChannel(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bucket, err := kv.New(b.Transport()).CreateBucket(ctx, "shut")
	if err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	defer bucket.Close()
	w, err := bucket.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	// Act
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Assert: channel drains and closes within a short window.
	select {
	case _, ok := <-w.Updates():
		if ok {
			t.Error("Updates emitted a value after Close")
		}
	case <-time.After(1 * time.Second):
		t.Fatal("Updates channel did not close after Watcher.Close")
	}
}

func TestKV_Watch_OnClosedBucketReturnsError(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bucket, err := kv.New(b.Transport()).CreateBucket(ctx, "dead")
	if err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	if err := bucket.Close(); err != nil {
		t.Fatalf("Close bucket: %v", err)
	}

	// Act
	_, err = bucket.Watch(ctx)

	// Assert
	if err == nil {
		t.Fatal("Watch on closed bucket should error")
	}
	if !errors.Is(err, kv.ErrBucketClosed) {
		t.Errorf("err = %v, want ErrBucketClosed", err)
	}
}
