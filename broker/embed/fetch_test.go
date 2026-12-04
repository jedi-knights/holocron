package embed_test

import (
	"context"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// PR I: sdk.Transport.Fetch is a bounded synchronous read primitive.
// Unlike Subscribe (long-lived stream), Fetch returns at most
// maxRecords and never blocks for new writes. Useful for cursor-based
// reads such as the object store's chunk-at-offset lookups.

func TestEmbed_Fetch_InprocReturnsRecordsAtOffset(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	if err := b.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	tr := b.Transport()
	producer, _ := sdk.NewProducer(tr)
	defer producer.Close()
	for i := 0; i < 5; i++ {
		if _, err := producer.Send(ctx, "events", proto.Record{Value: []byte{byte('a' + i)}}); err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
	}

	// Act: Fetch starting at offset 2, cap 10.
	recs, err := tr.Fetch(ctx, proto.PartitionRef{Topic: "events", Index: 0}, 2, 10)

	// Assert
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if len(recs) != 3 {
		t.Fatalf("got %d records, want 3 (offsets 2..4)", len(recs))
	}
	for i, r := range recs {
		if r.Offset != int64(i+2) {
			t.Errorf("rec %d offset = %d, want %d", i, r.Offset, i+2)
		}
		if r.Value[0] != byte('a'+i+2) {
			t.Errorf("rec %d value = %c, want %c", i, r.Value[0], 'a'+i+2)
		}
	}
}

func TestEmbed_Fetch_NetworkReturnsRecordsAtOffset(t *testing.T) {
	// Arrange: TCP transport version — proves Fetch works over the wire.
	b := embed.NewMemory()
	defer b.Close()
	if err := b.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	tr, err := holocronnet.Dial(addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer tr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for i := 0; i < 5; i++ {
		if _, err := tr.Publish(ctx, proto.PartitionRef{Topic: "events", Index: 0}, proto.Record{Value: []byte{byte('a' + i)}}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}

	// Act
	recs, err := tr.Fetch(ctx, proto.PartitionRef{Topic: "events", Index: 0}, 1, 2)

	// Assert
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("got %d records, want 2 (bounded by maxRecords)", len(recs))
	}
	if recs[0].Offset != 1 || recs[1].Offset != 2 {
		t.Errorf("offsets = [%d, %d], want [1, 2]", recs[0].Offset, recs[1].Offset)
	}
}

func TestEmbed_Fetch_EmptyRangeReturnsNoRecords(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	if err := b.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	tr := b.Transport()

	// Act: Fetch past HighWater (0) must return empty, not block.
	recs, err := tr.Fetch(ctx, proto.PartitionRef{Topic: "events", Index: 0}, 0, 10)

	// Assert
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if len(recs) != 0 {
		t.Errorf("got %d records, want 0 (no writes yet)", len(recs))
	}
}
