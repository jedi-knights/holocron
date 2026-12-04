package embed_test

import (
	"context"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// End-to-end companion to broker.TestBroker_SubscribeAdvancesCursorPastCompactionGaps.
// Before the fix in broker.pump, an SDK Consumer assigned to a compacted
// partition from offset 0 would receive the kept records two (or more)
// times because the broker's catch-up cursor advanced by batch length
// rather than by the max offset in the batch — a problem invisible on
// gap-free logs. The regression bites real consumers of KV buckets,
// whose topics are compacted by definition.
func TestEmbed_Consumer_CompactedTopicDeliversEachOffsetOnce(t *testing.T) {
	// Arrange: compaction-enabled broker, small segments to force
	// rollovers, a topic marked Compacted.
	dir := t.TempDir()
	tick := 200 * time.Millisecond

	b, err := embed.NewDisk(dir,
		embed.WithSegmentBytes(128),
		embed.WithRetentionInterval(tick),
		embed.WithCompaction(),
	)
	if err != nil {
		t.Fatalf("NewDisk: %v", err)
	}
	defer b.Close()

	if err := b.CreateTopic(embed.TopicSpec{
		Name: "kv-ish", PartitionCount: 1, Compacted: true,
	}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	producer, err := sdk.NewProducer(b.Transport())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer producer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Produce 3 duplicate writes per key across 4 keys plus a tail
	// record; with segCap=128 and ~96-byte payloads this spans many
	// sealed segments so the compactor has plenty to collapse.
	payload := make([]byte, 80)
	keys := []string{"a", "b", "c", "d"}
	for round := 0; round < 3; round++ {
		for _, k := range keys {
			if _, err := producer.Send(ctx, "kv-ish", proto.Record{Key: []byte(k), Value: payload}); err != nil {
				t.Fatalf("Send: %v", err)
			}
		}
	}
	if _, err := producer.Send(ctx, "kv-ish", proto.Record{Key: []byte("tail"), Value: payload}); err != nil {
		t.Fatalf("Send tail: %v", err)
	}

	// Let compaction run a few ticks so the catch-up read on Subscribe
	// below actually sees a gap.
	time.Sleep(4 * tick)

	// Act: consume from offset 0. A buggy pump would deliver each
	// surviving record multiple times.
	consumer, err := sdk.NewConsumer(b.Transport())
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	defer consumer.Close()
	if err := consumer.Assign(ctx, proto.PartitionRef{Topic: "kv-ish", Index: 0}, 0); err != nil {
		t.Fatalf("Assign: %v", err)
	}

	seen := make(map[int64]int)
	deadline := time.After(2 * time.Second)
collect:
	for {
		pollCtx, pollCancel := context.WithTimeout(ctx, 300*time.Millisecond)
		recs, err := consumer.Poll(pollCtx, 32)
		pollCancel()
		if err != nil {
			if ctx.Err() != nil {
				break collect
			}
			// deadline-exceeded on this poll just means no new records
			// arrived in the window — keep trying until the outer
			// deadline.
			select {
			case <-deadline:
				break collect
			default:
				continue
			}
		}
		if len(recs) == 0 {
			break collect
		}
		for _, r := range recs {
			seen[r.Offset]++
		}
	}

	// Assert: every surviving offset delivered exactly once.
	if len(seen) == 0 {
		t.Fatal("no records delivered — test is broken")
	}
	for off, n := range seen {
		if n != 1 {
			t.Errorf("offset %d delivered %d times, want 1", off, n)
		}
	}
	// Sanity: the compacted topic must have collapsed duplicates.
	// Four distinct keys + one tail + the active-segment overhang
	// gives at most a handful of records visible.
	if len(seen) > 12 {
		t.Errorf("compaction did not collapse duplicates on this partition: %d distinct offsets", len(seen))
	}
}
