package object_test

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/object"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// End-to-end object store over sdk/net (real TCP): a multi-chunk Put
// through the wire must round-trip bit-identically through Get on a
// fresh handle.
func TestObject_OverNetwork_MultiChunkPutGetRoundTrip(t *testing.T) {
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	m := object.New(tr)
	bucket, err := m.CreateBucket(ctx, "net")
	if err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	defer bucket.Close()

	payload := make([]byte, 300*1024)
	for i := range payload {
		payload[i] = byte((i * 7) % 251)
	}

	// Act: Put over the wire with small chunks to force multiple
	// Fetch round trips on the Get path.
	if _, err := bucket.Put(ctx, "big", bytes.NewReader(payload), object.WithChunkBytes(64*1024)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	// Fresh Manager and bucket handle to prove materialization comes
	// through the network, not shared state.
	reader, err := object.New(tr).OpenBucket(ctx, "net")
	if err != nil {
		t.Fatalf("OpenBucket: %v", err)
	}
	defer reader.Close()
	rc, err := reader.Get(ctx, "big")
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
