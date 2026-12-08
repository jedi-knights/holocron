package cluster

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/proto"
)

// Jepsen-style fault-injection tests. The common invariant across the
// whole suite: for every (topic, partition), post-nemesis every
// surviving node returns a contiguous offset sequence starting at 0,
// with record keys in production order, no gaps, no duplicates. See
// docs/jepsen/README.md for the plan and nemesis roadmap.

// TestJepsen_LeaderCrashPreservesPerPartitionOrdering proves that a
// hard leader crash mid-write preserves per-partition ordering: every
// record that got an ack before the crash remains durable; a new
// leader is elected from the survivors; subsequent records land
// contiguous with the pre-crash ones. Nemesis: `cluster.Close()`
// on the current leader (behaves like a SIGKILL — no graceful flush).
func TestJepsen_LeaderCrashPreservesPerPartitionOrdering(t *testing.T) {
	// Arrange — 3-node cluster, "events" topic with 1 partition.
	nodes := startCluster(t, 3)
	for _, n := range nodes {
		if err := n.cluster.WaitForLeader(5 * time.Second); err != nil {
			t.Fatalf("node %s: %v", n.id, err)
		}
	}
	ldr := leader(t, nodes, 5*time.Second)
	ctx := context.Background()

	if _, err := ldr.cluster.Apply(ctx, EncodeCreateTopic(CreateTopicCommand{
		Name:           "events",
		PartitionCount: 1,
	})); err != nil {
		t.Fatalf("create topic: %v", err)
	}

	// Act 1 — produce `beforeCrash` records via the original leader.
	// Keys encode production order so the ordering invariant can be
	// verified without relying on broker-assigned offsets alone.
	const beforeCrash = 30
	publish := func(l *node, i int) error {
		_, err := l.cluster.Apply(ctx, EncodeAppend(AppendCommand{
			Topic:     "events",
			Partition: 0,
			Offset:    OffsetUnstamped,
			Record: proto.Record{
				Key:   []byte(fmt.Sprintf("k%03d", i)),
				Value: []byte(fmt.Sprintf("v%03d", i)),
			},
		}))
		return err
	}
	for i := range beforeCrash {
		if err := publish(ldr, i); err != nil {
			t.Fatalf("pre-crash publish %d: %v", i, err)
		}
	}

	// Nemesis — SIGKILL-equivalent crash of the current leader.
	downID := ldr.id
	if err := ldr.cluster.Close(); err != nil {
		t.Fatalf("crash leader %s: %v", downID, err)
	}

	// Act 2 — wait for the survivors to elect a new leader, then
	// produce another batch so we observe post-crash writes landing
	// contiguous with pre-crash writes on both surviving nodes.
	survivors := make([]*node, 0, 2)
	for _, n := range nodes {
		if n.id != downID {
			survivors = append(survivors, n)
		}
	}
	newLdr := waitForLeaderAmong(t, survivors, 10*time.Second)
	const afterCrash = 30
	for i := beforeCrash; i < beforeCrash+afterCrash; i++ {
		if err := publish(newLdr, i); err != nil {
			t.Fatalf("post-crash publish %d: %v", i, err)
		}
	}

	// Assert — every survivor holds every acked record in order.
	expected := int64(beforeCrash + afterCrash)
	for _, n := range survivors {
		verifyContiguousKeys(t, n, "events", 0, expected, 5*time.Second)
	}
}

// waitForLeaderAmong is leader() restricted to a subset — used when a
// nemesis has removed one or more nodes from contention. Fails the
// test if no survivor claims leadership within timeout.
func waitForLeaderAmong(t *testing.T, candidates []*node, timeout time.Duration) *node {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, n := range candidates {
			if n.cluster.IsLeader() {
				return n
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("no new leader among %d survivors within %s", len(candidates), timeout)
	return nil
}

// verifyContiguousKeys asserts the Jepsen-suite invariant on one node:
// the partition holds exactly `want` records, offsets 0..want-1 in
// order, with keys k000..k{want-1} in production order. Waits up to
// `timeout` for the node's high water to reach `want` (replication
// settle time after a leader change is non-trivial).
func verifyContiguousKeys(t *testing.T, n *node, topic string, partition int32, want int64, timeout time.Duration) {
	t.Helper()
	p := proto.PartitionRef{Topic: topic, Index: partition}
	ctx := context.Background()
	deadline := time.Now().Add(timeout)
	var hw int64
	for time.Now().Before(deadline) {
		hw, _ = n.store.HighWater(ctx, p)
		if hw >= want {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if hw < want {
		t.Errorf("node %s high water = %d, want %d (replication did not settle)", n.id, hw, want)
		return
	}
	records, err := n.store.Read(ctx, p, 0, int(want))
	if err != nil {
		t.Errorf("node %s read: %v", n.id, err)
		return
	}
	if int64(len(records)) != want {
		t.Errorf("node %s read returned %d records, want %d", n.id, len(records), want)
		return
	}
	for i, r := range records {
		if r.Offset != int64(i) {
			t.Errorf("node %s record %d: offset=%d, want %d (contiguity violated)", n.id, i, r.Offset, i)
		}
		wantKey := fmt.Sprintf("k%03d", i)
		if string(r.Key) != wantKey {
			t.Errorf("node %s record %d: key=%q, want %q (production order violated)", n.id, i, r.Key, wantKey)
		}
	}
}
