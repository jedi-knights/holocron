package embed_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// Fifth and final slice of multi-tenancy isolation (Wave 1): cap how
// much on-disk bytes an account can hold per partition. Enforcement
// fires at retention tick, not CreateTopic — bytes-retention is a
// broker-side sweeper concern, and the proto.CreateTopicRequest
// carries no RetentionBytes field, so the natural seam is the retention
// loop that already runs WithSizeRetention's global cap.

func TestEmbed_AccountRetentionBytes_PrunesPerAccountCap(t *testing.T) {
	// Arrange: alice's per-partition bytes cap is tight; segments are
	// small so pruning the oldest two leaves the active + maybe one.
	dir := t.TempDir()
	cap := int64(512)

	b, err := embed.NewDisk(dir,
		// Sweeper off; this test drives it with FlushRetention. With a
		// ticker running, the `before` measurement below races the very
		// sweep it is meant to precede — the sweeper would often have
		// pruned during the produce loop, leaving `before` under the
		// precondition and failing the test on its own setup.
		embed.WithRetentionInterval(0),
		embed.WithSegmentBytes(128),
		embed.WithAccountRetentionBytes(map[string]int64{"alice": cap}),
	)
	if err != nil {
		t.Fatalf("NewDisk: %v", err)
	}
	defer b.Close()

	if err := b.CreateTopic(embed.TopicSpec{
		Name: "alice.events", PartitionCount: 1, Account: "alice",
	}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	producer, err := sdk.NewProducer(b.Transport())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer producer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	body := make([]byte, 64)
	for i := 0; i < 60; i++ {
		if _, err := producer.Send(ctx, "alice.events", proto.Record{Value: body}); err != nil {
			t.Fatalf("Send #%d: %v", i, err)
		}
	}

	partDir := filepath.Join(dir, "alice.events", "0")
	before := dirSize(t, partDir)
	if before < 2*cap {
		t.Fatalf("test needs enough data to exceed cap; got %d bytes, want >= %d", before, 2*cap)
	}

	// Act: exactly one retention pass.
	if err := b.FlushRetention(); err != nil {
		t.Fatalf("FlushRetention: %v", err)
	}

	// Assert: directory shrunk and is within a small multiple of the cap
	// (slack for the active segment, which is unprunable).
	after := dirSize(t, partDir)
	if after >= before {
		t.Fatalf("retention did not prune: before=%d after=%d", before, after)
	}
	if after > 4*cap {
		t.Fatalf("retention did not apply account cap: after=%d cap=%d", after, cap)
	}
}

func TestEmbed_AccountRetentionBytes_UnmatchedAccountNotPruned(t *testing.T) {
	// Arrange: alice has a cap; bob does not. Bob's topic must not be
	// pruned just because the sweeper is running.
	dir := t.TempDir()

	b, err := embed.NewDisk(dir,
		embed.WithRetentionInterval(0), // driven by FlushRetention
		embed.WithSegmentBytes(128),
		embed.WithAccountRetentionBytes(map[string]int64{"alice": 512}),
	)
	if err != nil {
		t.Fatalf("NewDisk: %v", err)
	}
	defer b.Close()

	if err := b.CreateTopic(embed.TopicSpec{
		Name: "bob.events", PartitionCount: 1, Account: "bob",
	}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	producer, err := sdk.NewProducer(b.Transport())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer producer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	body := make([]byte, 64)
	for i := 0; i < 60; i++ {
		if _, err := producer.Send(ctx, "bob.events", proto.Record{Value: body}); err != nil {
			t.Fatalf("Send #%d: %v", i, err)
		}
	}

	partDir := filepath.Join(dir, "bob.events", "0")
	before := dirSize(t, partDir)

	// Act — a real sweep runs, which is stronger than the sleep this
	// replaced: that only hoped a tick had fired.
	if err := b.FlushRetention(); err != nil {
		t.Fatalf("FlushRetention: %v", err)
	}

	// Assert: bob's partition is untouched — alice's cap must not apply
	// to any other account's topic.
	after := dirSize(t, partDir)
	if after < before {
		t.Fatalf("bob's partition should not be pruned: before=%d after=%d", before, after)
	}
}

func TestEmbed_AccountRetentionBytes_AccountCapOverridesGlobal(t *testing.T) {
	// Arrange: a loose global cap and a tight alice-specific cap. The
	// tighter per-account value must win on alice's topic.
	dir := t.TempDir()
	globalCap := int64(1 << 20) // 1 MiB — well above produced volume
	aliceCap := int64(512)

	b, err := embed.NewDisk(dir,
		// Same self-race as PrunesPerAccountCap above; this test had it
		// too and simply had not been caught yet.
		embed.WithRetentionInterval(0),
		embed.WithSegmentBytes(128),
		embed.WithSizeRetention(globalCap),
		embed.WithAccountRetentionBytes(map[string]int64{"alice": aliceCap}),
	)
	if err != nil {
		t.Fatalf("NewDisk: %v", err)
	}
	defer b.Close()

	if err := b.CreateTopic(embed.TopicSpec{
		Name: "alice.events", PartitionCount: 1, Account: "alice",
	}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	producer, err := sdk.NewProducer(b.Transport())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer producer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	body := make([]byte, 64)
	for i := 0; i < 60; i++ {
		if _, err := producer.Send(ctx, "alice.events", proto.Record{Value: body}); err != nil {
			t.Fatalf("Send #%d: %v", i, err)
		}
	}

	partDir := filepath.Join(dir, "alice.events", "0")
	before := dirSize(t, partDir)

	// Act
	if err := b.FlushRetention(); err != nil {
		t.Fatalf("FlushRetention: %v", err)
	}

	// Assert: the tight alice-cap (512) pruned, not the loose 1 MiB global.
	after := dirSize(t, partDir)
	if after >= before {
		t.Fatalf("retention did not prune: before=%d after=%d", before, after)
	}
	if after > 4*aliceCap {
		t.Fatalf("expected alice cap to apply: after=%d aliceCap=%d globalCap=%d", after, aliceCap, globalCap)
	}
}

func dirSize(t *testing.T, path string) int64 {
	t.Helper()
	var total int64
	// Retention is running concurrently and may delete sealed segment
	// files between Walk's directory listing and its lstat of each
	// entry. Treat ENOENT as "already pruned" and keep walking —
	// the point of this helper is a point-in-time size estimate,
	// not a strict manifest.
	err := filepath.Walk(path, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", path, err)
	}
	return total
}
