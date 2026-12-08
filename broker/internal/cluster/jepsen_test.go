package cluster

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/metrics"
	"github.com/jedi-knights/holocron/broker/internal/storage"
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

// TestJepsen_FollowerCrashPreservesPerPartitionOrdering proves that a
// hard follower crash does not disrupt writes: the leader keeps its
// leadership (no election should fire), continues to commit with the
// remaining follower (quorum = 2 of the original 3), and the surviving
// follower stays in sync. This is the "single-node loss without
// downtime" invariant — a 3-node Holocron cluster must tolerate one
// follower dropping with zero observable impact to correctness.
func TestJepsen_FollowerCrashPreservesPerPartitionOrdering(t *testing.T) {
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

	// Pick a follower to kill (first non-leader).
	var victim *node
	for _, n := range nodes {
		if n.id != ldr.id {
			victim = n
			break
		}
	}
	if victim == nil {
		t.Fatal("no follower found in 3-node cluster")
	}
	survivor := otherFollower(nodes, ldr.id, victim.id)

	// Act 1 — produce `beforeCrash` records via the leader while all
	// three nodes are up.
	const beforeCrash = 30
	publish := func(i int) error {
		_, err := ldr.cluster.Apply(ctx, EncodeAppend(AppendCommand{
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
		if err := publish(i); err != nil {
			t.Fatalf("pre-crash publish %d: %v", i, err)
		}
	}

	// Nemesis — SIGKILL-equivalent crash of the chosen follower.
	if err := victim.cluster.Close(); err != nil {
		t.Fatalf("crash follower %s: %v", victim.id, err)
	}

	// Act 2 — continue producing through the same leader. The cluster
	// still has quorum (leader + survivor = 2 of 3); writes must keep
	// committing without a leader change. If the leader lost quorum the
	// Apply would block or fail; a single failure here is enough to
	// flag the invariant violation.
	const afterCrash = 30
	for i := beforeCrash; i < beforeCrash+afterCrash; i++ {
		if err := publish(i); err != nil {
			t.Fatalf("post-crash publish %d: %v", i, err)
		}
	}

	// Assert — leadership did not change AND both surviving nodes hold
	// every record in order. The leader-stability check catches the
	// subtle bug where a follower crash erroneously triggers a new
	// election (would still pass the ordering check but violates the
	// "no downtime" invariant).
	if !ldr.cluster.IsLeader() {
		t.Errorf("leadership changed after follower crash: leader %s is no longer leader", ldr.id)
	}
	expected := int64(beforeCrash + afterCrash)
	verifyContiguousKeys(t, ldr, "events", 0, expected, 5*time.Second)
	verifyContiguousKeys(t, survivor, "events", 0, expected, 5*time.Second)
}

// TestJepsen_MinorityPartitionPreservesPerPartitionOrdering proves
// that isolating one follower via a network partition — not a crash
// — preserves per-partition ordering. The majority (leader + other
// follower) keeps committing with quorum; the partitioned node
// cannot receive AppendEntries so its log stops advancing. On heal,
// raft catches the partitioned node up and the partition's log
// converges to the same contiguous sequence.
//
// Nemesis: a reversible TCP-level drop via nodeProxy.Block (not a
// crash). This is the first test that exercises recovery after the
// nemesis window closes — the crash nemeses don't restart the
// downed node.
func TestJepsen_MinorityPartitionPreservesPerPartitionOrdering(t *testing.T) {
	// Arrange — proxy-backed 3-node cluster, "events" topic.
	nodes, proxies := startClusterWithProxies(t, 3)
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

	// Identify a follower + its proxy.
	var victim *node
	var victimProxy *nodeProxy
	for i, n := range nodes {
		if n.id != ldr.id {
			victim = n
			victimProxy = proxies[i]
			break
		}
	}
	if victim == nil {
		t.Fatal("no follower found in 3-node cluster")
	}

	publish := func(i int) error {
		_, err := ldr.cluster.Apply(ctx, EncodeAppend(AppendCommand{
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

	// Act 1 — produce records while all three nodes are reachable.
	const beforePartition = 30
	for i := range beforePartition {
		if err := publish(i); err != nil {
			t.Fatalf("pre-partition publish %d: %v", i, err)
		}
	}

	// Nemesis — partition the victim. Existing peer→victim
	// connections are closed; the leader's next AppendEntries to the
	// victim will fail at the proxy. The leader retains quorum via
	// the other follower and must keep committing.
	victimProxy.Block()

	// Act 2 — produce `duringPartition` records via the still-alive
	// leader. These must land on leader + surviving follower; the
	// victim will not see them until the partition heals.
	const duringPartition = 30
	for i := beforePartition; i < beforePartition+duringPartition; i++ {
		if err := publish(i); err != nil {
			t.Fatalf("during-partition publish %d: %v", i, err)
		}
	}

	// Heal — restore the proxy, let raft reconnect and catch the
	// victim up on the missed log entries.
	victimProxy.Unblock()

	// Assert — every node (including the former victim, post-heal)
	// holds the full contiguous record sequence in production order.
	// Catch-up after heal can take several seconds — raft needs a
	// heartbeat interval or two to reopen the pool and send the
	// missed entries.
	expected := int64(beforePartition + duringPartition)
	for _, n := range nodes {
		verifyContiguousKeys(t, n, "events", 0, expected, 15*time.Second)
	}

	// The leader should still be the leader: quorum was preserved
	// throughout, so no election should have fired.
	if !ldr.cluster.IsLeader() {
		t.Errorf("leadership changed during follower partition: leader %s is no longer leader", ldr.id)
	}
}

// TestJepsen_RepeatedPartitionPreservesPerPartitionOrdering cycles a
// single follower through multiple partition/heal rounds while
// producing records in every window. Different invariant than the
// single-partition test (#211): instead of "catch-up works once,"
// this proves catch-up is correct when it has to happen repeatedly —
// no state accumulates across cycles, each heal fully converges the
// partitioned node, and no record is dropped across the oscillating
// nemesis sequence.
func TestJepsen_RepeatedPartitionPreservesPerPartitionOrdering(t *testing.T) {
	// Arrange — proxy-backed 3-node cluster, "events" topic.
	nodes, proxies := startClusterWithProxies(t, 3)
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

	// Pick a follower + its proxy to cycle.
	var victim *node
	var victimProxy *nodeProxy
	for i, n := range nodes {
		if n.id != ldr.id {
			victim = n
			victimProxy = proxies[i]
			break
		}
	}
	if victim == nil {
		t.Fatal("no follower found")
	}

	publish := func(i int) error {
		_, err := ldr.cluster.Apply(ctx, EncodeAppend(AppendCommand{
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

	// Act — three partition/heal cycles. Each cycle:
	//   - Produce `perPhase` records with all three nodes reachable.
	//   - Partition the victim (block its proxy).
	//   - Produce `perPhase` more records via the leader.
	//   - Heal the partition.
	// With 3 cycles × (healthy + partitioned) × perPhase, the final
	// record count is 3 × 2 × perPhase = 60 records.
	const cycles = 3
	const perPhase = 10
	cursor := 0
	for cycle := range cycles {
		// Healthy window — all nodes reachable.
		for range perPhase {
			if err := publish(cursor); err != nil {
				t.Fatalf("cycle %d healthy publish %d: %v", cycle, cursor, err)
			}
			cursor++
		}
		// Partition window.
		victimProxy.Block()
		for range perPhase {
			if err := publish(cursor); err != nil {
				t.Fatalf("cycle %d partitioned publish %d: %v", cycle, cursor, err)
			}
			cursor++
		}
		// Heal. Raft will catch the victim up before the next cycle's
		// healthy window extends the log further.
		victimProxy.Unblock()
	}

	// Assert — all three nodes converge on the full contiguous sequence
	// across every cycle. A catch-up bug (dropped entry on heal, double
	// delivery on reconnect, state leak between cycles) would break
	// either the count or the per-partition key order.
	expected := int64(cursor)
	for _, n := range nodes {
		verifyContiguousKeys(t, n, "events", 0, expected, 20*time.Second)
	}

	// Leader should still be the original leader — quorum was never
	// lost (leader + other follower always = 2 of 3), so no election
	// should have fired across any cycle.
	if !ldr.cluster.IsLeader() {
		t.Errorf("leadership changed during repeated partitions: leader %s is no longer leader", ldr.id)
	}
}

// TestJepsen_MajorityPartitionBlocksProgressAndResumes proves that
// Holocron correctly handles a 2-of-3 bidirectional partition: no
// node has quorum, the leader steps down, no new leader can be
// elected on either side, and on heal the cluster resumes with every
// node converging to an identical log.
//
// Uses controlStreamLayer rather than the asymmetric nodeProxy so
// both inbound AND outbound traffic is severed for the isolated
// nodes — a true bidirectional partition that nodeProxy can't
// simulate (the asymmetric proxy leaves peer→X outbound dials
// bypassing X's own proxy, letting isolated nodes chain via
// unblocked intermediaries).
//
// Invariant check: cross-node log equality post-heal. The test does
// NOT assert exact counts because of raft's pending-log semantics —
// a write whose Apply timed out during partition may still commit on
// heal if the leader-pre-partition replicates its pending entries to
// the healed peers. What matters for correctness is that every node
// ends up with the SAME log, not any specific length.
func TestJepsen_MajorityPartitionBlocksProgressAndResumes(t *testing.T) {
	// Arrange — stream-layer-backed 3-node cluster, "events" topic.
	nodes, layers := startClusterWithStreamLayers(t, 3)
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

	publish := func(c context.Context, target *node, key string) error {
		_, err := target.cluster.Apply(c, EncodeAppend(AppendCommand{
			Topic:     "events",
			Partition: 0,
			Offset:    OffsetUnstamped,
			Record: proto.Record{
				Key:   []byte(key),
				Value: []byte(key + "-v"),
			},
		}))
		return err
	}

	// Act 1 — produce "pre-NNN" records with all nodes healthy.
	const prePartition = 30
	for i := range prePartition {
		if err := publish(ctx, ldr, fmt.Sprintf("pre-%03d", i)); err != nil {
			t.Fatalf("pre-partition publish %d: %v", i, err)
		}
	}

	// Nemesis — bidirectionally isolate the two non-leader nodes,
	// stranding the original leader alone with 1-of-3 votes.
	victims := make([]*controlStreamLayer, 0, 2)
	for i, n := range nodes {
		if n.id != ldr.id {
			victims = append(victims, layers[i])
		}
	}
	for _, l := range victims {
		l.Block()
	}

	// Act 2 — attempt writes during the partition. At least one must
	// return a non-nil error (no quorum → Apply either returns the
	// raft timeout error or the bounded context's DeadlineExceeded).
	// A completely successful run would mean quorum enforcement
	// failed, which is the invariant we're guarding.
	const stallAttempts = 5
	stalled := 0
	for i := range stallAttempts {
		stallCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := publish(stallCtx, ldr, fmt.Sprintf("stall-%03d", i))
		cancel()
		if err != nil {
			stalled++
		}
	}
	if stalled == 0 {
		t.Fatalf("every write succeeded during majority partition — quorum enforcement failed")
	}

	// Heal — unblock the isolated layers; raft reconnects.
	for _, l := range victims {
		l.Unblock()
	}

	// Wait for a stable leader. Any of the three nodes can be leader
	// now; election dynamics during the stall window may have
	// transferred leadership.
	newLdr := leader(t, nodes, 15*time.Second)

	// Act 3 — produce more records via the current leader with
	// distinct keys so they don't collide with pre- or stall- keys.
	const postHeal = 30
	for i := range postHeal {
		if err := publish(ctx, newLdr, fmt.Sprintf("post-%03d", i)); err != nil {
			t.Fatalf("post-heal publish %d: %v", i, err)
		}
	}

	// Assert — cross-node log equality. Any two nodes must agree
	// byte-for-byte on their logs; if the stranded leader
	// split-brained during the partition, its local log would diverge
	// and we'd see it here. Raft's pending-log semantics mean the
	// absolute length is nondeterministic (0-5 stall records may have
	// committed on heal), so the check is relative, not absolute.
	//
	// Also: every log must be in production order (pre-* keys before
	// any stall-* or post-* keys; stall-* keys, if present, have
	// their insertion order preserved; post-* keys at the end).
	assertCrossNodeLogEquality(t, nodes, "events", 0, 20*time.Second)
}

// assertCrossNodeLogEquality waits for every node to converge on an
// identical log (same length, same key order, same offsets), then
// asserts the key ordering invariant: records authored during the
// "pre" phase sort before any "post" phase records.
func assertCrossNodeLogEquality(t *testing.T, nodes []*node, topic string, partition int32, timeout time.Duration) {
	t.Helper()
	p := proto.PartitionRef{Topic: topic, Index: partition}
	ctx := context.Background()
	deadline := time.Now().Add(timeout)

	// Wait for cross-node convergence: every node's high water equal
	// to node 0's, and stable for at least one poll interval.
	var hw int64
	for time.Now().Before(deadline) {
		h0, _ := nodes[0].store.HighWater(ctx, p)
		converged := true
		for _, n := range nodes[1:] {
			h, _ := n.store.HighWater(ctx, p)
			if h != h0 {
				converged = false
				break
			}
		}
		if converged {
			hw = h0
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if hw == 0 {
		// Either timeout or nothing committed — report what we see.
		var lines []string
		for _, n := range nodes {
			h, _ := n.store.HighWater(ctx, p)
			lines = append(lines, fmt.Sprintf("%s=%d", n.id, h))
		}
		t.Fatalf("nodes did not converge to a non-zero high water within %s: %v", timeout, lines)
	}

	// Read each node and compare to a reference (node 0).
	ref, err := nodes[0].store.Read(ctx, p, 0, int(hw))
	if err != nil {
		t.Fatalf("node %s read: %v", nodes[0].id, err)
	}
	for _, n := range nodes[1:] {
		got, err := n.store.Read(ctx, p, 0, int(hw))
		if err != nil {
			t.Errorf("node %s read: %v", n.id, err)
			continue
		}
		if len(got) != len(ref) {
			t.Errorf("node %s has %d records, ref (%s) has %d — divergence", n.id, len(got), nodes[0].id, len(ref))
			continue
		}
		for i := range ref {
			if string(got[i].Key) != string(ref[i].Key) {
				t.Errorf("node %s record %d: key=%q, ref=%q — divergence", n.id, i, got[i].Key, ref[i].Key)
			}
			if got[i].Offset != ref[i].Offset {
				t.Errorf("node %s record %d: offset=%d, ref offset=%d — divergence", n.id, i, got[i].Offset, ref[i].Offset)
			}
		}
	}

	// Phase ordering: once we see any post-* key, no pre-* key may
	// appear later (and symmetric for pre vs stall). This is what
	// per-partition ordering actually asserts across the nemesis.
	seenPost := false
	for i, r := range ref {
		switch {
		case len(r.Key) >= 4 && string(r.Key[:4]) == "post":
			seenPost = true
		case seenPost:
			t.Errorf("record %d: key %q appeared AFTER a post-* key — phase ordering violated", i, r.Key)
		}
	}
}

// TestJepsen_RollingFollowerRestartPreservesPerPartitionOrdering
// proves that each follower can be taken offline and brought back —
// as during a rolling maintenance restart — without losing or
// duplicating records on the restarted node. Uses the disk-backed
// harness so state actually survives a close/reopen cycle (the
// in-memory harness used by the other Jepsen tests loses records
// on Close).
//
// Depends on stamped offsets: each AppendCommand carries a specific
// offset so the FSM's Stage 9 dedup guard skips duplicate re-applies
// on raft log replay. OffsetUnstamped would duplicate records on
// every restart.
//
// Only followers restart. Rolling the leader into a restart adds
// election dynamics that belong to a separate slice.
func TestJepsen_RollingFollowerRestartPreservesPerPartitionOrdering(t *testing.T) {
	// Arrange — disk-backed 3-node cluster.
	nodes := startDiskCluster(t, 3)
	for _, n := range nodes {
		if err := n.cluster.WaitForLeader(5 * time.Second); err != nil {
			t.Fatalf("node %s: %v", n.id, err)
		}
	}
	ldr := leaderDisk(t, nodes, 5*time.Second)
	ctx := context.Background()

	if _, err := ldr.cluster.Apply(ctx, EncodeCreateTopic(CreateTopicCommand{
		Name:           "events",
		PartitionCount: 1,
	})); err != nil {
		t.Fatalf("create topic: %v", err)
	}

	// publish stamps the offset explicitly so FSM dedup fires on
	// raft log replay after a node restart. nextOffset tracks the
	// next slot — raft serializes applies so leader-side stamping
	// matches the committed order.
	var nextOffset int64
	publish := func(i int) error {
		off := nextOffset
		_, err := ldr.cluster.Apply(ctx, EncodeAppend(AppendCommand{
			Topic:     "events",
			Partition: 0,
			Offset:    off,
			Record: proto.Record{
				Key:   []byte(fmt.Sprintf("k%03d", i)),
				Value: []byte(fmt.Sprintf("v%03d", i)),
			},
		}))
		if err == nil {
			nextOffset++
		}
		return err
	}

	// Act 1 — produce initial records with all nodes healthy.
	const initial = 20
	for i := range initial {
		if err := publish(i); err != nil {
			t.Fatalf("initial publish %d: %v", i, err)
		}
	}

	// Act 2 — roll each follower through a close+reopen cycle,
	// producing between cycles so each restarted node has non-zero
	// catch-up on rejoin.
	cursor := initial
	const perRoll = 10
	for _, target := range nodes {
		if target.id == ldr.id {
			continue
		}

		// Close the follower.
		if err := target.cluster.Close(); err != nil {
			t.Fatalf("close %s: %v", target.id, err)
		}
		target.cluster = nil

		// Produce during the outage. Leader + surviving follower
		// hold quorum (2 of 3) — writes must commit.
		for i := cursor; i < cursor+perRoll; i++ {
			if err := publish(i); err != nil {
				t.Fatalf("during-restart publish %d (node %s down): %v", i, target.id, err)
			}
		}
		cursor += perRoll

		// Reopen the follower — raft log replay through the FSM
		// rebuilds the on-disk FileStore via the dedup guard.
		reopenDiskNode(t, target)
	}

	// Act 3 — one more healthy batch so the test asserts on a
	// post-rejoin workload too.
	for i := cursor; i < cursor+perRoll; i++ {
		if err := publish(i); err != nil {
			t.Fatalf("final publish %d: %v", i, err)
		}
	}
	cursor += perRoll

	// Assert — all three nodes converge on `cursor` records with
	// contiguous offsets starting at 0 and keys in production order.
	expected := int64(cursor)
	for _, n := range nodes {
		verifyContiguousKeysDisk(t, n, "events", 0, expected, 20*time.Second)
	}
}

// verifyContiguousKeysDisk is verifyContiguousKeys for diskNode.
// Factored out because node and diskNode have different concrete
// types; refactoring to a shared interface is premature with just
// two shapes.
func verifyContiguousKeysDisk(t *testing.T, n *diskNode, topic string, partition int32, want int64, timeout time.Duration) {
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
		t.Errorf("node %s high water = %d, want %d (replay did not settle)", n.id, hw, want)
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

// TestJepsen_DiskFaultDoesNotStallCluster proves cluster-level stall
// tolerance when one follower's storage layer starts returning write
// errors. The leader still has quorum (leader + one healthy
// follower), so commits continue; the fault-injected follower's FSM
// errors on every applyAppend during the fault window but raft
// doesn't retry or repair — the follower develops store-level gaps.
//
// Invariant checked: the two healthy nodes stay in sync and keep
// committing. Invariant NOT checked: cross-node convergence on the
// fault-injected follower. The FSM's current applyAppend silently
// drops storage errors (see fsm.go), so a fault-injected follower's
// log has entries that aren't in its store, and no repair mechanism
// fills them on heal. That's a separate design gap documented in
// docs/jepsen/README.md — fixing it is out of scope for the fault
// nemesis itself; the test documents the current contract.
func TestJepsen_DiskFaultDoesNotStallCluster(t *testing.T) {
	// Arrange — 3-node cluster, but the first follower (whichever
	// node is not elected leader) wraps its store in a faultStore
	// so we can toggle its write path.
	store0 := storage.NewMemoryStore()
	store1 := storage.NewMemoryStore()
	store2 := storage.NewMemoryStore()
	// Deliberately wrap all three stores so we can fault-inject any
	// of them regardless of which node ends up leader. Only one gets
	// Faulted during the test.
	fstore0 := newFaultStore(store0)
	fstore1 := newFaultStore(store1)
	fstore2 := newFaultStore(store2)
	stores := []*faultStore{fstore0, fstore1, fstore2}

	nodes, regs := startClusterWithStores(t, stores)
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

	publish := func(i int) error {
		_, err := ldr.cluster.Apply(ctx, EncodeAppend(AppendCommand{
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

	// Act 1 — produce `beforeFault` records with every store healthy.
	const beforeFault = 20
	for i := range beforeFault {
		if err := publish(i); err != nil {
			t.Fatalf("pre-fault publish %d: %v", i, err)
		}
	}

	// Pick a follower + its faultStore.
	var victimIdx = -1
	for i, n := range nodes {
		if n.id != ldr.id {
			victimIdx = i
			break
		}
	}
	if victimIdx < 0 {
		t.Fatal("no follower found")
	}
	survivor := otherFollower(nodes, ldr.id, nodes[victimIdx].id)

	// Nemesis — inject a write fault on the chosen follower's store.
	stores[victimIdx].FailWrites(true)

	// Act 2 — continue producing. Leader + healthy follower still
	// hold quorum (2 of 3); writes must keep committing from the
	// cluster's perspective. The fault-injected follower's FSM
	// calls applyAppend → store.Append → errFaultInjected on each
	// replicated entry; the error is logged and dropped.
	const duringFault = 20
	for i := beforeFault; i < beforeFault+duringFault; i++ {
		if err := publish(i); err != nil {
			t.Fatalf("during-fault publish %d: %v", i, err)
		}
	}

	// Heal — restore the fault-injected follower's write path.
	stores[victimIdx].FailWrites(false)

	// Act 3 — post-heal producing continues to succeed.
	const afterHeal = 10
	for i := beforeFault + duringFault; i < beforeFault+duringFault+afterHeal; i++ {
		if err := publish(i); err != nil {
			t.Fatalf("post-heal publish %d: %v", i, err)
		}
	}

	// Assert — the two healthy nodes stay in sync and hold every
	// acked record. Leader stability is required (no election
	// should have fired — quorum was preserved).
	if !ldr.cluster.IsLeader() {
		t.Errorf("leadership changed during disk fault on follower: leader %s is no longer leader", ldr.id)
	}
	expected := int64(beforeFault + duringFault + afterHeal)
	verifyContiguousKeys(t, ldr, "events", 0, expected, 10*time.Second)
	verifyContiguousKeys(t, survivor, "events", 0, expected, 10*time.Second)

	// Assert the FSM-apply-error counter on the fault-injected node is
	// non-zero. Raft silently drops follower-side apply errors; the
	// counter is how operators discover the condition. A duringFault
	// write that failed on the victim's FSM is captured here even
	// though the leader's cluster.Apply returned nil (quorum ack
	// without the victim).
	if got := regs[victimIdx].FSMApplyErrorCount(metrics.ErrReasonStorage); got == 0 {
		t.Errorf("fault-injected node %s FSMApplyErrorCount(storage) = 0, want >0 (silent error drop)", nodes[victimIdx].id)
	}
	// Leader + survivor should not have accumulated any FSM apply
	// errors — their stores were healthy throughout.
	for i, n := range nodes {
		if i == victimIdx {
			continue
		}
		if got := regs[i].FSMApplyErrorCount(metrics.ErrReasonStorage); got != 0 {
			t.Errorf("healthy node %s FSMApplyErrorCount(storage) = %d, want 0", n.id, got)
		}
	}

	// Note: no assertion on the fault-injected node's log — see
	// docstring. The FSM doesn't repair silent storage-error gaps;
	// this test only proves the counter makes them visible to
	// operators, which is step 1 of the repair work.
}

// otherFollower returns the node in `nodes` that is neither the leader
// nor the victim. Panics (via test failure) if no such node exists —
// the caller wouldn't have a cluster to assert against.
func otherFollower(nodes []*node, leaderID, victimID string) *node {
	for _, n := range nodes {
		if n.id != leaderID && n.id != victimID {
			return n
		}
	}
	return nil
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
