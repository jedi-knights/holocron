package holocron_test

import (
	"context"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/connect"
	mirror "github.com/jedi-knights/holocron/connect/holocron"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// TestMirror_EndToEnd proves the connect/holocron mirror source
// pumps records from a remote broker into the local Connect worker,
// which publishes them to the local broker. Two brokers A and B;
// records published to A appear on B through the mirror.
func TestMirror_EndToEnd(t *testing.T) {
	// Arrange — brokers A and B.
	ba := embed.NewMemory()
	defer ba.Close()
	addrA, err := ba.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen A: %v", err)
	}
	if err := ba.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 2}); err != nil {
		t.Fatalf("CreateTopic A: %v", err)
	}

	bb := embed.NewMemory()
	defer bb.Close()
	if err := bb.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 2}); err != nil {
		t.Fatalf("CreateTopic B: %v", err)
	}

	// Pre-seed records on A across both partitions so the mirror
	// has something to drain on first Poll.
	seedTr, err := holocronnet.Dial(addrA)
	if err != nil {
		t.Fatalf("Dial A seed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	seeded := map[string]bool{} // record values we expect on B
	for i := 0; i < 6; i++ {
		part := proto.PartitionRef{Topic: "events", Index: int32(i % 2)}
		val := []byte{byte('a' + i)}
		if _, err := seedTr.Publish(ctx, part, proto.Record{Value: val}); err != nil {
			t.Fatalf("seed publish %d: %v", i, err)
		}
		seeded[string(val)] = true
	}
	_ = seedTr.Close()

	// Act — worker on B with a mirror source pointed at A.
	w, err := connect.NewWorker(bb.Transport())
	if err != nil {
		t.Fatal(err)
	}
	src := mirror.NewSource(mirror.SourceConfig{
		Name:        "mirror-A-to-B",
		Addr:        addrA,
		SourceTopic: "events",
		TargetTopic: "events",
	})
	// Request two tasks — one per partition — so both partitions
	// drain in parallel.
	if err := w.AddSource(src, 2); err != nil {
		t.Fatalf("AddSource: %v", err)
	}
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = w.Stop() }()

	// Assert — read from B via its in-proc transport (same process,
	// no need to Listen on B).
	consumer, err := sdk.NewConsumer(bb.Transport())
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	if err := consumer.Assign(ctx, proto.PartitionRef{Topic: "events", Index: 0}, 0); err != nil {
		t.Fatalf("Assign 0: %v", err)
	}
	if err := consumer.Assign(ctx, proto.PartitionRef{Topic: "events", Index: 1}, 0); err != nil {
		t.Fatalf("Assign 1: %v", err)
	}

	got := map[string]bool{}
	deadline := time.Now().Add(5 * time.Second)
	for len(got) < len(seeded) && time.Now().Before(deadline) {
		pollCtx, pcancel := context.WithTimeout(ctx, 500*time.Millisecond)
		recs, err := consumer.Poll(pollCtx, 32)
		pcancel()
		if err != nil && ctx.Err() == nil {
			t.Fatalf("Poll: %v", err)
		}
		for _, r := range recs {
			got[string(r.Value)] = true
		}
	}

	if len(got) != len(seeded) {
		t.Fatalf("mirror delivered %d distinct records to B, want %d (got=%v)", len(got), len(seeded), got)
	}
	for v := range seeded {
		if !got[v] {
			t.Errorf("value %q missing from B", v)
		}
	}
}
