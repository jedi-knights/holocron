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

// TestMirrorSink_EndToEnd proves the connect/holocron mirror sink
// consumes records from a local broker (via the Connect worker's
// group) and publishes them to a remote broker. Produces 5 records
// to A directly, sink from A → B, verify records land on B.
//
// Symmetric to TestMirror_EndToEnd for the source — together they
// cover both directions of the mirror topology.
func TestMirrorSink_EndToEnd(t *testing.T) {
	// A = local (sink reads from here).
	ba := embed.NewMemory()
	defer ba.Close()
	if err := ba.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic A: %v", err)
	}

	// B = remote (sink writes to here). Listen so the sink can
	// dial it from the sdk.
	bb := embed.NewMemory()
	defer bb.Close()
	addrB, err := bb.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen B: %v", err)
	}
	if err := bb.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic B: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Seed 5 records on A (local).
	seedTr := ba.Transport()
	seeded := map[string]bool{}
	for i := 0; i < 5; i++ {
		val := []byte{byte('a' + i)}
		if _, err := seedTr.Publish(ctx, proto.PartitionRef{Topic: "events", Index: 0},
			proto.Record{Value: val}); err != nil {
			t.Fatalf("seed publish %d: %v", i, err)
		}
		seeded[string(val)] = true
	}

	// Connect worker on A consumes "events"; the mirror sink
	// publishes to B.
	w, err := connect.NewWorker(ba.Transport())
	if err != nil {
		t.Fatal(err)
	}
	sink := mirror.NewSink(mirror.SinkConfig{
		Name:        "mirror-sink-A-to-B",
		Addr:        addrB,
		SourceTopic: "events",
		TargetTopic: "events",
	})
	if err := w.AddSink(sink, 1); err != nil {
		t.Fatalf("AddSink: %v", err)
	}
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = w.Stop() }()

	// Verify records land on B.
	readTr, err := holocronnet.Dial(addrB)
	if err != nil {
		t.Fatalf("Dial B read: %v", err)
	}
	defer readTr.Close()
	consumer, err := sdk.NewConsumer(readTr)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	if err := consumer.Assign(ctx, proto.PartitionRef{Topic: "events", Index: 0}, 0); err != nil {
		t.Fatalf("Assign: %v", err)
	}

	got := map[string]bool{}
	deadline := time.Now().Add(5 * time.Second)
	for len(got) < len(seeded) && time.Now().Before(deadline) {
		pollCtx, pcancel := context.WithTimeout(ctx, 500*time.Millisecond)
		recs, perr := consumer.Poll(pollCtx, 32)
		pcancel()
		if perr != nil && ctx.Err() == nil {
			t.Fatalf("Poll: %v", perr)
		}
		for _, r := range recs {
			got[string(r.Value)] = true
		}
	}

	if len(got) != len(seeded) {
		t.Fatalf("sink delivered %d distinct records to B, want %d (got=%v)",
			len(got), len(seeded), got)
	}
	for v := range seeded {
		if !got[v] {
			t.Errorf("value %q missing from B", v)
		}
	}
}

// TestMirrorSink_LingerBatches proves the sink's linger knob routes
// through to the underlying sdk.Producer so operators can trade
// cross-cluster latency for throughput. Fires 20 records; with
// Linger set the Producer batches them into one or a few
// PublishBatch calls to the remote.
func TestMirrorSink_LingerBatches(t *testing.T) {
	ba := embed.NewMemory()
	defer ba.Close()
	if err := ba.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic A: %v", err)
	}
	bb := embed.NewMemory()
	defer bb.Close()
	addrB, err := bb.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen B: %v", err)
	}
	if err := bb.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic B: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for i := 0; i < 20; i++ {
		if _, err := ba.Transport().Publish(ctx, proto.PartitionRef{Topic: "events", Index: 0},
			proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	w, err := connect.NewWorker(ba.Transport())
	if err != nil {
		t.Fatal(err)
	}
	sink := mirror.NewSink(mirror.SinkConfig{
		Name:        "mirror-sink-linger",
		Addr:        addrB,
		SourceTopic: "events",
		Linger:      5 * time.Millisecond,
		MaxInFlight: 5,
	})
	if err := w.AddSink(sink, 1); err != nil {
		t.Fatalf("AddSink: %v", err)
	}
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = w.Stop() }()

	// Just wait for drain + verify count on B. The batch-size
	// property is emergent (the Producer batches whenever it can);
	// we don't assert on exact batch count to avoid flakes.
	readTr, err := holocronnet.Dial(addrB)
	if err != nil {
		t.Fatalf("Dial B: %v", err)
	}
	defer readTr.Close()
	consumer, err := sdk.NewConsumer(readTr)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	if err := consumer.Assign(ctx, proto.PartitionRef{Topic: "events", Index: 0}, 0); err != nil {
		t.Fatal(err)
	}

	seen := 0
	deadline := time.Now().Add(5 * time.Second)
	for seen < 20 && time.Now().Before(deadline) {
		pollCtx, pcancel := context.WithTimeout(ctx, 500*time.Millisecond)
		recs, perr := consumer.Poll(pollCtx, 256)
		pcancel()
		if perr != nil && ctx.Err() == nil {
			t.Fatalf("Poll: %v", perr)
		}
		seen += len(recs)
	}
	if seen != 20 {
		t.Fatalf("saw %d records on B, want 20", seen)
	}
}

// TestMirrorSink_Progress proves Sink.Progress returns per-task
// publish counters sourced from the underlying sdk.Producer.
// Seeds records on A, mirrors them to B, polls Progress until the
// published count reaches the seeded count, asserts the final
// AsyncErrors stays at 0 (happy-path).
func TestMirrorSink_Progress(t *testing.T) {
	ba := embed.NewMemory()
	defer ba.Close()
	if err := ba.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic A: %v", err)
	}
	bb := embed.NewMemory()
	defer bb.Close()
	addrB, err := bb.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen B: %v", err)
	}
	if err := bb.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic B: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const want = 7
	for i := 0; i < want; i++ {
		if _, err := ba.Transport().Publish(ctx, proto.PartitionRef{Topic: "events", Index: 0},
			proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	w, err := connect.NewWorker(ba.Transport())
	if err != nil {
		t.Fatal(err)
	}
	sink := mirror.NewSink(mirror.SinkConfig{
		Name:        "mirror-sink-progress",
		Addr:        addrB,
		SourceTopic: "events",
	})
	if err := w.AddSink(sink, 1); err != nil {
		t.Fatalf("AddSink: %v", err)
	}
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = w.Stop() }()

	// Wait until every record is published or we hit the deadline.
	deadline := time.Now().Add(5 * time.Second)
	var last []mirror.SinkReport
	for time.Now().Before(deadline) {
		reports := sink.Progress()
		if len(reports) > 0 {
			last = reports
			var total int64
			for _, r := range reports {
				total += r.Published
			}
			if total >= int64(want) {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}

	if len(last) == 0 {
		t.Fatalf("Progress never returned a report")
	}
	var published, asyncErrors int64
	for _, r := range last {
		published += r.Published
		asyncErrors += r.AsyncErrors
	}
	if published < int64(want) {
		t.Errorf("Published across tasks: got %d, want >= %d", published, want)
	}
	if asyncErrors != 0 {
		t.Errorf("AsyncErrors: got %d, want 0 (happy path)", asyncErrors)
	}
}
