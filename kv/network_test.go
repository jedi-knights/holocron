package kv_test

import (
	"context"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/kv"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// End-to-end network path for PR H: kv.Manager driven over sdk/net
// (real TCP) must produce the same semantics as the inproc path. Put,
// Get, and Watch all round-trip through the wire.
func TestKV_OverNetwork_PutGetWatchRoundTrip(t *testing.T) {
	// Arrange: start a broker with a TCP listener, dial it, build a
	// Manager over the network transport.
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	tr, err := holocronnet.Dial(addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer tr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	m := kv.New(tr)
	bucket, err := m.CreateBucket(ctx, "net")
	if err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	defer bucket.Close()

	// Act: Put -> Watch sees it -> Get returns the value.
	w, err := bucket.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer w.Close()

	rev, err := bucket.Put(ctx, "k", []byte("over-the-wire"))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Assert: Watch delivers the Put update.
	select {
	case upd, ok := <-w.Updates():
		if !ok {
			t.Fatal("Updates channel closed early")
		}
		if upd.Op != kv.OpPut {
			t.Errorf("Op = %v, want OpPut", upd.Op)
		}
		if upd.Key != "k" {
			t.Errorf("Key = %q, want k", upd.Key)
		}
		if string(upd.Value) != "over-the-wire" {
			t.Errorf("Value = %q, want over-the-wire", upd.Value)
		}
		if upd.Revision != rev {
			t.Errorf("Revision = %d, want %d", upd.Revision, rev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Put update over the wire")
	}

	// And Get on a FRESH bucket handle (forcing materialization over
	// the network) sees the value too.
	reader, err := kv.New(tr).OpenBucket(ctx, "net")
	if err != nil {
		t.Fatalf("OpenBucket: %v", err)
	}
	defer reader.Close()
	value, _, found, err := reader.Get(ctx, "k")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !found {
		t.Fatal("reader Get did not see the networked Put")
	}
	if string(value) != "over-the-wire" {
		t.Errorf("reader Get value = %q, want over-the-wire", value)
	}
}

func TestKV_OverNetwork_CreateBucket_IsIdempotent(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	tr, err := holocronnet.Dial(addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer tr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m := kv.New(tr)
	first, err := m.CreateBucket(ctx, "idem-net")
	if err != nil {
		t.Fatalf("first CreateBucket: %v", err)
	}
	defer first.Close()

	// Act
	second, err := m.CreateBucket(ctx, "idem-net")

	// Assert
	if err != nil {
		t.Fatalf("second CreateBucket over the wire should be idempotent: %v", err)
	}
	defer second.Close()
}
