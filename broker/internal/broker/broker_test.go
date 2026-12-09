package broker

import (
	"bytes"
	"context"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/groups"
	"github.com/jedi-knights/holocron/broker/internal/metrics"
	"github.com/jedi-knights/holocron/broker/internal/storage"
	"github.com/jedi-knights/holocron/broker/internal/topic"
	"github.com/jedi-knights/holocron/proto"
)

func newTestBroker(t *testing.T, name string, partitions int32) (*Broker, proto.PartitionRef) {
	t.Helper()
	store := storage.NewMemoryStore()
	registry := topic.NewRegistry()
	if err := registry.Create(topic.Spec{Name: name, PartitionCount: partitions}); err != nil {
		t.Fatal(err)
	}
	b := New(store, registry)
	return b, proto.PartitionRef{Topic: name, Index: 0}
}

func TestBroker_PublishAssignsOffsets(t *testing.T) {
	b, p := newTestBroker(t, "t", 1)
	ctx := context.Background()
	for i := range 3 {
		off, err := b.Publish(ctx, p, proto.Record{Value: []byte("x")})
		if err != nil {
			t.Fatal(err)
		}
		if off != int64(i) {
			t.Fatalf("offset %d: got %d", i, off)
		}
	}
}

// TestBroker_PublishBatchNonCluster_MatchesSequentialPublish proves
// PublishBatch on a non-cluster broker lands the same offsets as the
// equivalent sequential Publish loop. #233 introduces PublishBatch
// to amortize cluster-mode Raft apply cost; the non-cluster path
// must preserve the historical loop-over-Publish behavior (including
// per-record dedup, subscriber fan-out, and offset assignment) so
// handleProduceBatch can route through PublishBatch unconditionally.
func TestBroker_PublishBatchNonCluster_MatchesSequentialPublish(t *testing.T) {
	b, p := newTestBroker(t, "t", 1)
	ctx := context.Background()
	records := []proto.Record{
		{Value: []byte("a")},
		{Value: []byte("b")},
		{Value: []byte("c")},
	}
	base, err := b.PublishBatch(ctx, p, records)
	if err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}
	if base != 0 {
		t.Errorf("baseOffset: got %d, want 0", base)
	}
	got, err := b.Read(ctx, p, 0, len(records))
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != len(records) {
		t.Fatalf("read %d records, want %d", len(got), len(records))
	}
	for i, r := range got {
		if r.Offset != int64(i) {
			t.Errorf("records[%d].Offset: got %d, want %d", i, r.Offset, i)
		}
		if string(r.Value) != string(records[i].Value) {
			t.Errorf("records[%d].Value: got %q, want %q", i, r.Value, records[i].Value)
		}
	}
}

// TestBroker_PublishBatchNonCluster_EmptyNoop proves an empty batch
// is a no-op — handleProduceBatch guards against this at the server
// boundary today, but the broker-level contract should match so a
// future caller that submits an empty batch directly doesn't trip.
func TestBroker_PublishBatchNonCluster_EmptyNoop(t *testing.T) {
	b, p := newTestBroker(t, "t", 1)
	off, err := b.PublishBatch(context.Background(), p, nil)
	if err != nil {
		t.Fatalf("PublishBatch(nil): %v", err)
	}
	if off != 0 {
		t.Errorf("empty-batch offset: got %d, want 0", off)
	}
}

// TestBroker_DedupEvictsStaleProducerEntries proves the per-broker
// dedup table prunes entries for producers that have been silent
// longer than the configured TTL. Without eviction the map would
// grow unbounded as producers come and go.
//
// The test sets a very short TTL, publishes one record under a
// producer ID, sleeps past the TTL, then publishes a fresh
// sequence-zero record under the same producer ID. Without
// eviction the broker would still see the original entry and
// dedup the new write (since seq 0 <= the previously-stored
// seq 0); with eviction the entry is pruned and the new record
// lands at a fresh offset.
func TestBroker_DedupEvictsStaleProducerEntries(t *testing.T) {
	// Arrange — broker with a short dedup TTL.
	store := storage.NewMemoryStore()
	registry := topic.NewRegistry()
	if err := registry.Create(topic.Spec{Name: "t", PartitionCount: 1}); err != nil {
		t.Fatal(err)
	}
	b := New(store, registry, WithDedupTTL(50*time.Millisecond))
	ctx := context.Background()
	p := proto.PartitionRef{Topic: "t", Index: 0}

	withProducer := func(id string, seq uint64, value string) proto.Record {
		var seqBytes [8]byte
		for i := 7; i >= 0; i-- {
			seqBytes[i] = byte(seq)
			seq >>= 8
		}
		return proto.Record{
			Value: []byte(value),
			Headers: []proto.Header{
				{Key: proto.HeaderProducerID, Value: []byte(id)},
				{Key: proto.HeaderProducerSeq, Value: seqBytes[:]},
			},
		}
	}

	// Act — first publish.
	if _, err := b.Publish(ctx, p, withProducer("producer-A", 0, "first")); err != nil {
		t.Fatal(err)
	}

	// Sleep past the TTL so the entry is stale.
	time.Sleep(80 * time.Millisecond)

	// A fresh seq=0 from the same producer should land at a NEW
	// offset (the prior entry was pruned, so the broker treats
	// this as a brand-new producer).
	off, err := b.Publish(ctx, p, withProducer("producer-A", 0, "second"))
	if err != nil {
		t.Fatal(err)
	}
	if off != 1 {
		t.Errorf("post-eviction publish: got offset %d, want 1 (eviction failed — record was deduped)", off)
	}
}

// TestBroker_PublishDeduplicatesRetriedSequence proves that a
// producer retrying a Publish with the same (producer-id, sequence)
// after a successful append doesn't double-store the record. The
// broker recognizes the duplicate via the producer-id and sequence
// headers, returns the original offset, and leaves the partition
// unchanged.
//
// Without this, an at-least-once retry path would surface as
// duplicates downstream — the central correctness gap producer
// idempotency exists to close.
func TestBroker_PublishDeduplicatesRetriedSequence(t *testing.T) {
	// Arrange
	b, p := newTestBroker(t, "t", 1)
	ctx := context.Background()
	withProducer := func(id string, seq uint64, value string) proto.Record {
		var seqBytes [8]byte
		for i := 7; i >= 0; i-- {
			seqBytes[i] = byte(seq)
			seq >>= 8
		}
		return proto.Record{
			Value: []byte(value),
			Headers: []proto.Header{
				{Key: proto.HeaderProducerID, Value: []byte(id)},
				{Key: proto.HeaderProducerSeq, Value: seqBytes[:]},
			},
		}
	}

	// Act — first publish at seq 0 succeeds and gets offset 0.
	off0, err := b.Publish(ctx, p, withProducer("producer-A", 0, "first"))
	if err != nil {
		t.Fatal(err)
	}
	if off0 != 0 {
		t.Fatalf("first publish offset: got %d, want 0", off0)
	}

	// Retry the same (producer-id, seq) with the SAME payload — the
	// broker should detect the duplicate and return the original offset.
	off0Retry, err := b.Publish(ctx, p, withProducer("producer-A", 0, "first"))
	if err != nil {
		t.Fatalf("retry publish: %v", err)
	}
	if off0Retry != 0 {
		t.Errorf("retry publish offset: got %d, want 0 (dedup should return original)", off0Retry)
	}

	// A new sequence (1) lands at offset 1.
	off1, err := b.Publish(ctx, p, withProducer("producer-A", 1, "second"))
	if err != nil {
		t.Fatal(err)
	}
	if off1 != 1 {
		t.Fatalf("seq 1 publish offset: got %d, want 1", off1)
	}

	// Assert — only two records actually persisted: offsets 0 and 1.
	got, err := b.Read(ctx, p, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("partition contents: got %d records, want 2 (dedup failed)", len(got))
	}
	if string(got[0].Value) != "first" || string(got[1].Value) != "second" {
		t.Errorf("partition contents in unexpected order: %q, %q", got[0].Value, got[1].Value)
	}
}

func TestBroker_RejectsUnknownTopic(t *testing.T) {
	store := storage.NewMemoryStore()
	registry := topic.NewRegistry()
	b := New(store, registry)
	_, err := b.Publish(context.Background(), proto.PartitionRef{Topic: "nope", Index: 0}, proto.Record{})
	if err == nil {
		t.Fatal("expected error for unknown topic")
	}
}

func TestBroker_RejectsOutOfRangePartition(t *testing.T) {
	b, _ := newTestBroker(t, "t", 2)
	_, err := b.Publish(context.Background(), proto.PartitionRef{Topic: "t", Index: 5}, proto.Record{})
	if err == nil {
		t.Fatal("expected error for out-of-range partition")
	}
}

func TestBroker_SubscribeReceivesLiveRecords(t *testing.T) {
	b, p := newTestBroker(t, "t", 1)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	ch, err := b.Subscribe(ctx, p, 0)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := b.Publish(ctx, p, proto.Record{Value: []byte("hello")}); err != nil {
		t.Fatal(err)
	}

	select {
	case r, ok := <-ch:
		if !ok {
			t.Fatal("channel closed before record arrived")
		}
		if string(r.Value) != "hello" {
			t.Fatalf("got %q, want hello", r.Value)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for record")
	}
}

func TestBroker_SubscribeReplaysHistory(t *testing.T) {
	b, p := newTestBroker(t, "t", 1)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	for i := range 3 {
		if _, err := b.Publish(ctx, p, proto.Record{Value: []byte{byte('a' + i)}}); err != nil {
			t.Fatal(err)
		}
	}

	ch, err := b.Subscribe(ctx, p, 0)
	if err != nil {
		t.Fatal(err)
	}

	for i := range 3 {
		select {
		case r := <-ch:
			if r.Offset != int64(i) {
				t.Fatalf("record %d: got offset %d", i, r.Offset)
			}
		case <-ctx.Done():
			t.Fatalf("timed out at record %d", i)
		}
	}
}

func TestBroker_FanOutsToMultipleSubscribers(t *testing.T) {
	b, p := newTestBroker(t, "t", 1)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	const subs = 3
	chans := make([]<-chan proto.Record, 0, subs)
	for range subs {
		ch, err := b.Subscribe(ctx, p, 0)
		if err != nil {
			t.Fatal(err)
		}
		chans = append(chans, ch)
	}

	if _, err := b.Publish(ctx, p, proto.Record{Value: []byte("broadcast")}); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	wg.Add(subs)
	for _, ch := range chans {
		go func(ch <-chan proto.Record) {
			defer wg.Done()
			select {
			case r := <-ch:
				if string(r.Value) != "broadcast" {
					t.Errorf("got %q", r.Value)
				}
			case <-ctx.Done():
				t.Error("subscriber timed out")
			}
		}(ch)
	}
	wg.Wait()
}

// gappedStore wraps a MemoryStore and presents a Read view that omits
// the first `firstKept` offsets, simulating what a consumer sees of a
// partition after log compaction has dropped early segments. Non-Read
// methods delegate to the underlying store.
type gappedStore struct {
	*storage.MemoryStore
	firstKept int64
	hw        int64
}

func (g *gappedStore) Read(ctx context.Context, p proto.PartitionRef, fromOffset int64, maxRecords int) ([]proto.Record, error) {
	if fromOffset < g.firstKept {
		fromOffset = g.firstKept
	}
	return g.MemoryStore.Read(ctx, p, fromOffset, maxRecords)
}

func (g *gappedStore) HighWater(ctx context.Context, p proto.PartitionRef) (int64, error) {
	return g.hw, nil
}

func TestBroker_SubscribeAdvancesCursorPastCompactionGaps(t *testing.T) {
	// Arrange: 10 records on disk; a gappedStore presents only offsets
	// 5..9 as readable (compaction has dropped 0..4). A buggy pump
	// that advances cursor += len(records) would re-read 5..9 twice
	// (first pass sees 5 records → cursor=5; second pass reads from 5,
	// sees 5..9 again → cursor=10; loop exits). Correct behavior:
	// deliver 5..9 exactly once.
	mem := storage.NewMemoryStore()
	registry := topic.NewRegistry()
	if err := registry.Create(topic.Spec{Name: "t", PartitionCount: 1}); err != nil {
		t.Fatal(err)
	}
	p := proto.PartitionRef{Topic: "t", Index: 0}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for i := 0; i < 10; i++ {
		if _, err := mem.Append(ctx, p, proto.Record{Value: []byte{byte('a' + i)}}); err != nil {
			t.Fatal(err)
		}
	}
	store := &gappedStore{MemoryStore: mem, firstKept: 5, hw: 10}
	b := New(store, registry)

	// Act
	ch, err := b.Subscribe(ctx, p, 0)
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[int64]int)
	timeout := time.After(1 * time.Second)
	done := false
	for !done {
		select {
		case r, ok := <-ch:
			if !ok {
				done = true
				break
			}
			seen[r.Offset]++
			// Collecting each kept offset exactly once is enough to
			// finish the catch-up phase.
			if len(seen) == 5 {
				// Drain any leftover for a short window to catch
				// duplicates the buggy pump would emit.
				grace := time.After(200 * time.Millisecond)
			drain:
				for {
					select {
					case r, ok := <-ch:
						if !ok {
							break drain
						}
						seen[r.Offset]++
					case <-grace:
						break drain
					}
				}
				done = true
			}
		case <-timeout:
			t.Fatal("timed out collecting records")
		}
	}

	// Assert: exactly offsets 5..9, each exactly once.
	for off := int64(5); off < 10; off++ {
		if seen[off] != 1 {
			t.Errorf("offset %d: got %d deliveries, want 1 (non-1 = pump replay bug)", off, seen[off])
		}
	}
	for off, n := range seen {
		if off < 5 || off >= 10 {
			t.Errorf("unexpected offset %d (seen %d times)", off, n)
		}
	}
}

func TestBroker_SubscribeFromOffsetSkipsEarlier(t *testing.T) {
	b, p := newTestBroker(t, "t", 1)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	for range 5 {
		if _, err := b.Publish(ctx, p, proto.Record{Value: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}

	ch, err := b.Subscribe(ctx, p, 3)
	if err != nil {
		t.Fatal(err)
	}

	for i := 3; i < 5; i++ {
		select {
		case r := <-ch:
			if r.Offset != int64(i) {
				t.Fatalf("got offset %d, want %d", r.Offset, i)
			}
		case <-ctx.Done():
			t.Fatalf("timed out at %d", i)
		}
	}
}

// TestBroker_AppendNotifyFiresOnPublish proves that AppendNotify's
// channel closes when a record is published to the partition. This
// is the primitive the server-side long-poll Fetch uses to wake up
// instantly rather than polling every 25 ms.
func TestBroker_AppendNotifyFiresOnPublish(t *testing.T) {
	b, p := newTestBroker(t, "t", 1)
	ctx := context.Background()

	notify := b.AppendNotify(p)

	// Before any Publish the channel must still be open.
	select {
	case <-notify:
		t.Fatal("AppendNotify closed before any Publish")
	default:
	}

	if _, err := b.Publish(ctx, p, proto.Record{Value: []byte("x")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case <-notify:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("AppendNotify did not close after Publish")
	}
}

// TestBroker_AppendNotifyRearmsAfterFire proves that a fresh
// AppendNotify after a Publish returns a NEW channel (not the
// already-closed one). Each consumer registration is good for one
// Publish and must be re-armed.
func TestBroker_AppendNotifyRearmsAfterFire(t *testing.T) {
	b, p := newTestBroker(t, "t", 1)
	ctx := context.Background()

	first := b.AppendNotify(p)
	if _, err := b.Publish(ctx, p, proto.Record{Value: []byte("a")}); err != nil {
		t.Fatalf("Publish a: %v", err)
	}
	<-first // consume the fire

	second := b.AppendNotify(p)
	select {
	case <-second:
		t.Fatal("AppendNotify returned an already-closed channel after re-arming")
	default:
	}

	if _, err := b.Publish(ctx, p, proto.Record{Value: []byte("b")}); err != nil {
		t.Fatalf("Publish b: %v", err)
	}
	select {
	case <-second:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("re-armed AppendNotify did not close after second Publish")
	}
}

// TestBroker_AppendNotifyFanOutToMultipleWaiters proves that every
// waiter on the same partition's AppendNotify wakes up on Publish —
// the channel is closed, which releases all receivers at once.
func TestBroker_AppendNotifyFanOutToMultipleWaiters(t *testing.T) {
	b, p := newTestBroker(t, "t", 1)
	ctx := context.Background()

	const waiters = 4
	notify := b.AppendNotify(p)
	var wg sync.WaitGroup
	wg.Add(waiters)
	for range waiters {
		go func() {
			defer wg.Done()
			select {
			case <-notify:
			case <-time.After(500 * time.Millisecond):
				t.Error("waiter did not wake")
			}
		}()
	}
	// Give goroutines time to park on the channel.
	time.Sleep(10 * time.Millisecond)
	if _, err := b.Publish(ctx, p, proto.Record{Value: []byte("x")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	wg.Wait()
}

// Error-path RPCs must bump the per-reason error counters so operators
// can alert on validation storms, failover windows, and storage pain
// separately. Covered through the public Publish/Read surface against a
// broker with a metrics registry attached, observed via the registry's
// error accessors — same signal Prometheus scrapes would see.
func TestBroker_PublishBumpsValidationError(t *testing.T) {
	// Arrange
	store := storage.NewMemoryStore()
	registry := topic.NewRegistry()
	if err := registry.Create(topic.Spec{Name: "t", PartitionCount: 1}); err != nil {
		t.Fatal(err)
	}
	m := metrics.New()
	b := New(store, registry, WithMetrics(m))
	bogus := proto.PartitionRef{Topic: "does-not-exist", Index: 0}

	// Act
	if _, err := b.Publish(context.Background(), bogus, proto.Record{Value: []byte("x")}); err == nil {
		t.Fatal("Publish on unknown topic: expected error, got nil")
	}

	// Assert — validation bumped, request counter untouched (counts
	// only validated RPCs), no spurious bumps to other reasons.
	if got := m.ProduceErrorCount(metrics.ErrReasonValidation); got != 1 {
		t.Errorf("ProduceErrorCount(validation): got %d, want 1", got)
	}
	if got := m.ProduceRequests.Load(); got != 0 {
		t.Errorf("ProduceRequests: got %d, want 0", got)
	}
	for _, r := range []metrics.ErrorReason{metrics.ErrReasonNotLeader, metrics.ErrReasonStorage, metrics.ErrReasonInternal} {
		if got := m.ProduceErrorCount(r); got != 0 {
			t.Errorf("ProduceErrorCount(%d): got %d, want 0", r, got)
		}
	}
}

func TestBroker_ReadBumpsValidationError(t *testing.T) {
	// Arrange
	store := storage.NewMemoryStore()
	registry := topic.NewRegistry()
	if err := registry.Create(topic.Spec{Name: "t", PartitionCount: 1}); err != nil {
		t.Fatal(err)
	}
	m := metrics.New()
	b := New(store, registry, WithMetrics(m))
	bogus := proto.PartitionRef{Topic: "t", Index: 99}

	// Act
	if _, err := b.Read(context.Background(), bogus, 0, 10); err == nil {
		t.Fatal("Read on out-of-range partition: expected error, got nil")
	}

	// Assert
	if got := m.FetchErrorCount(metrics.ErrReasonValidation); got != 1 {
		t.Errorf("FetchErrorCount(validation): got %d, want 1", got)
	}
	if got := m.FetchRequests.Load(); got != 0 {
		t.Errorf("FetchRequests: got %d, want 0", got)
	}
	for _, r := range []metrics.ErrorReason{metrics.ErrReasonNotLeader, metrics.ErrReasonStorage, metrics.ErrReasonInternal} {
		if got := m.FetchErrorCount(r); got != 0 {
			t.Errorf("FetchErrorCount(%d): got %d, want 0", r, got)
		}
	}
}

// LagSnapshot is the scrape-time source for the consumer-lag gauge.
// Covered through the public surface: publish records to advance high
// water, commit offsets via the group manager, assert that the samples
// returned carry {topic, partition, group, lag} with lag =
// high_water − committed_offset. NoOffset entries are skipped so a
// group that joined but never committed doesn't emit noise.
func TestBroker_LagSnapshot_ComputesHighWaterMinusCommitted(t *testing.T) {
	// Arrange
	store := storage.NewMemoryStore()
	registry := topic.NewRegistry()
	if err := registry.Create(topic.Spec{Name: "events", PartitionCount: 2}); err != nil {
		t.Fatal(err)
	}
	gm := groups.NewManager(groups.NewMemoryOffsetStore(), registry.PartitionsFor)
	b := New(store, registry, WithGroupManager(gm))

	// Seed each partition with enough records to make lag non-trivial.
	ctx := context.Background()
	for i := 0; i < 10; i++ {
		if _, err := b.Publish(ctx, proto.PartitionRef{Topic: "events", Index: 0}, proto.Record{Value: []byte("x")}); err != nil {
			t.Fatalf("publish p0: %v", err)
		}
	}
	for i := 0; i < 5; i++ {
		if _, err := b.Publish(ctx, proto.PartitionRef{Topic: "events", Index: 1}, proto.Record{Value: []byte("x")}); err != nil {
			t.Fatalf("publish p1: %v", err)
		}
	}
	// Join registers the group in Manager.List so LagSnapshot can
	// iterate it — committing without joining is possible but produces
	// an "inactive" group the snapshot doesn't currently surface.
	if _, err := gm.Join("workers", "", []string{"events"}); err != nil {
		t.Fatalf("join: %v", err)
	}
	// workers: committed 7 on p0, committed 2 on p1 → lag 3, lag 3.
	if err := gm.Commit("workers", "events", 0, 7); err != nil {
		t.Fatal(err)
	}
	if err := gm.Commit("workers", "events", 1, 2); err != nil {
		t.Fatal(err)
	}

	// Act
	samples := b.LagSnapshot(ctx)

	// Assert
	sort.Slice(samples, func(i, j int) bool { return samples[i].Partition < samples[j].Partition })
	if len(samples) != 2 {
		t.Fatalf("samples: got %d, want 2 (%+v)", len(samples), samples)
	}
	want := []metrics.LagSample{
		{Topic: "events", Partition: 0, Group: "workers", Lag: 3},
		{Topic: "events", Partition: 1, Group: "workers", Lag: 3},
	}
	for i, got := range samples {
		if got != want[i] {
			t.Errorf("samples[%d]: got %+v, want %+v", i, got, want[i])
		}
	}
}

func TestBroker_LagSnapshot_NoGroupManagerReturnsNil(t *testing.T) {
	// Arrange — broker without group manager.
	b, _ := newTestBroker(t, "t", 1)

	// Act + Assert
	if got := b.LagSnapshot(context.Background()); got != nil {
		t.Errorf("LagSnapshot without group manager: got %+v, want nil", got)
	}
}

// TestBroker_LagSnapshot_IncludesInactiveGroups covers the gap that
// the single-partition lag test (#206) explicitly flagged: a group
// that committed offsets and then lost every member must still
// appear on the lag gauge. Operators need to see stranded commits,
// not just live sessions.
//
// Setup produces records, has a group Join + Commit, then has
// everyone Leave so the group drops out of Manager.List(). The
// snapshot must still surface the stranded group via the offset
// store's ListGroups.
func TestBroker_LagSnapshot_IncludesInactiveGroups(t *testing.T) {
	// Arrange
	store := storage.NewMemoryStore()
	registry := topic.NewRegistry()
	if err := registry.Create(topic.Spec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatal(err)
	}
	gm := groups.NewManager(groups.NewMemoryOffsetStore(), registry.PartitionsFor)
	b := New(store, registry, WithGroupManager(gm))
	ctx := context.Background()

	for i := 0; i < 10; i++ {
		if _, err := b.Publish(ctx, proto.PartitionRef{Topic: "events", Index: 0}, proto.Record{Value: []byte("x")}); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}

	// Join → Commit → Leave so the group becomes inactive but its
	// commit survives in the OffsetStore.
	join, err := gm.Join("stranded", "", []string{"events"})
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	if err := gm.Commit("stranded", "events", 0, 4); err != nil {
		t.Fatal(err)
	}
	if err := gm.Leave("stranded", join.MemberID); err != nil {
		t.Fatalf("leave: %v", err)
	}
	// Precondition: group is no longer in the active list.
	for _, g := range gm.List() {
		if g.Name == "stranded" && g.MemberCount > 0 {
			t.Fatalf("precondition: group still has members (%d), Leave did not drop it", g.MemberCount)
		}
	}

	// Act
	samples := b.LagSnapshot(ctx)

	// Assert — the stranded group surfaces with lag = 10 - 4 = 6.
	var got *metrics.LagSample
	for i := range samples {
		if samples[i].Group == "stranded" {
			got = &samples[i]
			break
		}
	}
	if got == nil {
		t.Fatalf("stranded group missing from LagSnapshot: %+v", samples)
	}
	if got.Topic != "events" || got.Partition != 0 || got.Lag != 6 {
		t.Errorf("stranded sample: got %+v, want {events 0 stranded 6}", got)
	}
}

// Latency histograms observe every handler invocation — successes and
// failures alike — so the histogram reflects the full workload shape.
// Covered through the public Publish/Read surface against a broker
// with a metrics registry attached; assertion is on the Prometheus
// exposition (the same signal operators see).
func TestBroker_PublishAndRead_ObserveDurationHistograms(t *testing.T) {
	// Arrange
	store := storage.NewMemoryStore()
	registry := topic.NewRegistry()
	if err := registry.Create(topic.Spec{Name: "t", PartitionCount: 1}); err != nil {
		t.Fatal(err)
	}
	m := metrics.New()
	b := New(store, registry, WithMetrics(m))
	ctx := context.Background()
	p := proto.PartitionRef{Topic: "t", Index: 0}

	// Act — 3 publishes (success) + 1 publish (validation fail), then
	// 2 reads (success). Histogram should show count=4 for produce,
	// count=2 for fetch.
	for range 3 {
		if _, err := b.Publish(ctx, p, proto.Record{Value: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.Publish(ctx, proto.PartitionRef{Topic: "nope", Index: 0}, proto.Record{Value: []byte("x")}); err == nil {
		t.Fatal("expected error for unknown topic")
	}
	for range 2 {
		if _, err := b.Read(ctx, p, 0, 10); err != nil {
			t.Fatal(err)
		}
	}

	// Assert — scrape the registry, check _count lines. Bucket values
	// are host-dependent (actual durations), but _count is deterministic.
	var buf bytes.Buffer
	if err := m.WritePrometheus(&buf); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{
		"holocron_produce_duration_seconds_count 4",
		"holocron_fetch_duration_seconds_count 2",
		"# TYPE holocron_produce_duration_seconds histogram",
		"# TYPE holocron_fetch_duration_seconds histogram",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in exposition:\n%s", want, out)
		}
	}
}
