package embed_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// Per-topic compaction (Wave 2, PR C — KV prerequisite). Compaction
// opt-in moves from broker-wide to a per-topic `Compacted` flag so a
// single broker can host KV-style compacted topics alongside
// append-only log topics. The broker-level embed.WithCompaction()
// keeps meaning: it drives whether the sweeper runs at all. Inside
// the sweeper, only partitions whose owning topic has Compacted:true
// are compacted.
//
// Observable: for the same produce workload (duplicate keys across
// sealed segments), the compacted topic's partition directory
// shrinks (sealed segments collapse into one); the non-compacted
// topic's directory on the same broker is untouched.
//
// dirSize is defined in account_retention_bytes_test.go in this
// same package.

func TestEmbed_PerTopicCompaction_CompactedTopicShrinksNotTheOther(t *testing.T) {
	// Arrange: one broker, compaction sweeper on, two topics — one
	// marked Compacted, one not. Small segments force rollover so
	// duplicate keys land in sealed segments where compaction can see
	// them.
	dir := t.TempDir()

	b, err := embed.NewDisk(dir,
		embed.WithSegmentBytes(128),
		// Sweeper off; driven explicitly below. A running ticker can
		// compact during the produce loop, so the `before` measurement
		// is already post-compaction and the shrink assertion fails.
		embed.WithRetentionInterval(0),
		embed.WithCompaction(),
	)
	if err != nil {
		t.Fatalf("NewDisk: %v", err)
	}
	defer b.Close()

	if err := b.CreateTopic(embed.TopicSpec{
		Name: "kv-ish", PartitionCount: 1, Compacted: true,
	}); err != nil {
		t.Fatalf("CreateTopic(kv-ish): %v", err)
	}
	if err := b.CreateTopic(embed.TopicSpec{
		Name: "log-ish", PartitionCount: 1, Compacted: false,
	}); err != nil {
		t.Fatalf("CreateTopic(log-ish): %v", err)
	}

	producer, err := sdk.NewProducer(b.Transport())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer producer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Act: produce the same four keys three times each to both topics,
	// then a distinct tail record to seal the last duplicate-bearing
	// segment.
	payload := make([]byte, 80)
	keys := [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d")}
	for round := 0; round < 3; round++ {
		for _, k := range keys {
			for _, topic := range []string{"kv-ish", "log-ish"} {
				if _, err := producer.Send(ctx, topic, proto.Record{Key: k, Value: payload}); err != nil {
					t.Fatalf("Send round=%d key=%q topic=%s: %v", round, k, topic, err)
				}
			}
		}
	}
	for _, topic := range []string{"kv-ish", "log-ish"} {
		if _, err := producer.Send(ctx, topic, proto.Record{Key: []byte("tail"), Value: payload}); err != nil {
			t.Fatalf("Send tail %s: %v", topic, err)
		}
	}

	kvBefore := dirSize(t, filepath.Join(dir, "kv-ish", "0"))
	logBefore := dirSize(t, filepath.Join(dir, "log-ish", "0"))
	if kvBefore == 0 || logBefore == 0 {
		t.Fatalf("test needs data on disk before compaction: kv=%d log=%d", kvBefore, logBefore)
	}

	// Act: exactly one compaction pass.
	if err := b.FlushRetention(); err != nil {
		t.Fatalf("FlushRetention: %v", err)
	}

	// Assert: compacted topic shrunk; non-compacted topic did not.
	kvAfter := dirSize(t, filepath.Join(dir, "kv-ish", "0"))
	logAfter := dirSize(t, filepath.Join(dir, "log-ish", "0"))
	if kvAfter >= kvBefore {
		t.Errorf("compacted topic did not shrink: kv before=%d after=%d", kvBefore, kvAfter)
	}
	if logAfter < logBefore {
		t.Errorf("non-compacted topic unexpectedly shrunk: log before=%d after=%d", logBefore, logAfter)
	}
}

func TestEmbed_PerTopicCompaction_SweeperOffLeavesCompactedFlagInert(t *testing.T) {
	// Arrange: no WithCompaction() on the broker. Even a topic marked
	// Compacted:true must not be compacted — the broker-wide switch
	// is the "sweeper is enabled" gate. This keeps the two-level
	// opt-in explicit: operator enables the sweeper, topic opts in.
	dir := t.TempDir()
	tick := 100 * time.Millisecond

	b, err := embed.NewDisk(dir,
		embed.WithSegmentBytes(128),
		embed.WithRetentionInterval(tick),
		// deliberately NO WithCompaction()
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

	producer, _ := sdk.NewProducer(b.Transport())
	defer producer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	payload := make([]byte, 80)
	for round := 0; round < 3; round++ {
		for _, k := range [][]byte{[]byte("a"), []byte("b")} {
			if _, err := producer.Send(ctx, "kv-ish", proto.Record{Key: k, Value: payload}); err != nil {
				t.Fatalf("Send: %v", err)
			}
		}
	}
	if _, err := producer.Send(ctx, "kv-ish", proto.Record{Key: []byte("tail"), Value: payload}); err != nil {
		t.Fatalf("Send tail: %v", err)
	}

	before := dirSize(t, filepath.Join(dir, "kv-ish", "0"))

	time.Sleep(3 * tick)

	// Assert: directory untouched — sweeper disabled, flag is inert.
	after := dirSize(t, filepath.Join(dir, "kv-ish", "0"))
	if after < before {
		t.Errorf("compaction ran with sweeper off: before=%d after=%d", before, after)
	}
}
