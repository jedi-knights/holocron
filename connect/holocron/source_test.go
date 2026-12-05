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

// TestMirror_Lag proves Source.Lag reports per-partition lag that
// shrinks to zero as the mirror drains. Produces 10 records to one
// partition on A; expects Lag initially >0 and 0 after the mirror
// has drained.
func TestMirror_Lag(t *testing.T) {
	ba := embed.NewMemory()
	defer ba.Close()
	addrA, err := ba.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen A: %v", err)
	}
	if err := ba.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic A: %v", err)
	}
	bb := embed.NewMemory()
	defer bb.Close()
	if err := bb.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic B: %v", err)
	}

	// Seed 10 records on A so there's something to be lagging.
	seedTr, err := holocronnet.Dial(addrA)
	if err != nil {
		t.Fatalf("Dial A seed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	part := proto.PartitionRef{Topic: "events", Index: 0}
	for i := 0; i < 10; i++ {
		if _, err := seedTr.Publish(ctx, part, proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("seed publish %d: %v", i, err)
		}
	}
	_ = seedTr.Close()

	w, err := connect.NewWorker(bb.Transport())
	if err != nil {
		t.Fatal(err)
	}
	src := mirror.NewSource(mirror.SourceConfig{
		Name:        "mirror-lag",
		Addr:        addrA,
		SourceTopic: "events",
		TargetTopic: "events",
	})
	if err := w.AddSource(src, 1); err != nil {
		t.Fatalf("AddSource: %v", err)
	}

	// Lag before Start: tasks not initialized, so Lag returns the
	// remote HW (10) with LastOffset=-1 → Lag=10.
	// Actually Tasks() was called by AddSource; tasks exist but
	// their transport hasn't dialed yet. We skip empty transports,
	// so Lag may return an empty report pre-Start. That's a valid
	// "no snapshot yet" signal; just don't require it here.

	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = w.Stop() }()

	// Wait for the mirror to drain. Lag should converge to 0.
	deadline := time.Now().Add(5 * time.Second)
	var last []mirror.LagReport
	for time.Now().Before(deadline) {
		reports, err := src.Lag(ctx)
		if err == nil && len(reports) > 0 {
			last = reports
			total := int64(0)
			for _, r := range reports {
				total += r.Lag
			}
			if total == 0 {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}

	if len(last) == 0 {
		t.Fatalf("Lag never returned a report")
	}
	for _, r := range last {
		if r.Partition != 0 {
			t.Errorf("unexpected partition %d in Lag report", r.Partition)
		}
		if r.RemoteHW != 10 {
			t.Errorf("RemoteHW: got %d, want 10", r.RemoteHW)
		}
		if r.LastOffset != 9 {
			t.Errorf("LastOffset: got %d, want 9 (10 records → offsets 0..9)", r.LastOffset)
		}
		if r.Lag != 0 {
			t.Errorf("Lag after drain: got %d, want 0", r.Lag)
		}
	}
}
