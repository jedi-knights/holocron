package cluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"github.com/jedi-knights/holocron/broker/internal/nettest"
	"github.com/jedi-knights/holocron/broker/internal/storage"
	"github.com/jedi-knights/holocron/broker/internal/topic"
	"github.com/jedi-knights/holocron/proto"
)

type node struct {
	id      string
	dir     string
	store   *storage.MemoryStore
	regsity *topic.Registry
	cluster *Cluster
}

func startCluster(t *testing.T, n int) []*node {
	return startClusterWithLogger(t, n, nil)
}

// startClusterWithLogger is the same as startCluster but injects a
// shared *slog.Logger on every node's cluster.Config so audit-log
// tests can capture Apply lines into a buffer.
func startClusterWithLogger(t *testing.T, n int, logger *slog.Logger) []*node {
	t.Helper()
	var nodes []*node
	nettest.WithFreshPorts(t, n, func(addrs []string) error {
		peers := make([]Peer, n)
		for i := range n {
			peers[i] = Peer{ID: fmt.Sprintf("n%d", i+1), Addr: addrs[i]}
		}

		nodes = make([]*node, 0, n)
		for i := range n {
			dir := filepath.Join(t.TempDir(), fmt.Sprintf("n%d", i+1))
			store := storage.NewMemoryStore()
			registry := topic.NewRegistry()
			fsm := NewFSM(store, registry)
			cl, err := New(Config{
				NodeID:    peers[i].ID,
				BindAddr:  addrs[i],
				DataDir:   dir,
				Peers:     peers,
				Bootstrap: i == 0,
				Logger:    logger,
			}, fsm)
			if err != nil {
				// Hand back a clean slate: withFreshPorts may call
				// this again with different addresses.
				for _, built := range nodes {
					_ = built.cluster.Close()
				}
				nodes = nil
				return err
			}
			nodes = append(nodes, &node{
				id:      peers[i].ID,
				dir:     dir,
				store:   store,
				regsity: registry,
				cluster: cl,
			})
		}
		return nil
	})
	t.Cleanup(func() {
		for _, n := range nodes {
			_ = n.cluster.Close()
		}
	})
	return nodes
}

// leader scans the cluster, returning the leader node. Fails the test if
// none is found within timeout.
func leader(t *testing.T, nodes []*node, timeout time.Duration) *node {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			if n.cluster.IsLeader() {
				return n
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no leader within %s", timeout)
	return nil
}

func TestCluster_SingleNodeBootstrapElectsLeader(t *testing.T) {
	nodes := startCluster(t, 1)
	// 5 s budget: with the stage-5 hardened defaults (2 s heartbeat,
	// 2 s election) a fresh node needs ~2-3 s before its first election
	// fires. Tests of the old 1 s-heartbeat defaults could get away
	// with 2 s; raise to match the production startup reality.
	if err := nodes[0].cluster.WaitForLeader(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if !nodes[0].cluster.IsLeader() {
		t.Fatal("single-node cluster did not elect itself")
	}
}

// TestCluster_Defaults_ApplyHardenedRaftConfig proves the Config
// zero-values resolve to the stage-5 hardened defaults, not
// hashicorp/raft's own 1s-heartbeat / 64-MaxAppendEntries defaults.
// The vs-cluster bench (see #236) showed stock defaults lose leadership
// under sustained apply load on APFS; raising the timeouts and the
// batch size is the stability baseline production clusters need.
func TestCluster_Defaults_ApplyHardenedRaftConfig(t *testing.T) {
	nodes := startCluster(t, 1)
	resolved := nodes[0].cluster.cfg
	// Timeouts: raised from hashicorp/raft's 1s default.
	if resolved.HeartbeatTimeout != defaultHeartbeatTimeout {
		t.Errorf("HeartbeatTimeout: got %s, want %s", resolved.HeartbeatTimeout, defaultHeartbeatTimeout)
	}
	if resolved.ElectionTimeout != defaultElectionTimeout {
		t.Errorf("ElectionTimeout: got %s, want %s", resolved.ElectionTimeout, defaultElectionTimeout)
	}
	if resolved.LeaderLeaseTimeout != defaultLeaderLeaseTimeout {
		t.Errorf("LeaderLeaseTimeout: got %s, want %s", resolved.LeaderLeaseTimeout, defaultLeaderLeaseTimeout)
	}
	// Batching: raised from hashicorp/raft's 64 default.
	if resolved.MaxAppendEntries != defaultMaxAppendEntries {
		t.Errorf("MaxAppendEntries: got %d, want %d", resolved.MaxAppendEntries, defaultMaxAppendEntries)
	}
	// Fsync cadence: default is the async-periodic mode.
	if resolved.LogStoreFsyncInterval != defaultLogStoreFsyncInterval {
		t.Errorf("LogStoreFsyncInterval: got %s, want %s", resolved.LogStoreFsyncInterval, defaultLogStoreFsyncInterval)
	}
}

// TestCluster_Defaults_PreservesExplicitOverrides proves a caller's
// non-zero Config fields survive to the resolved Config (defaults
// only fill zero-value fields). Operators with faster storage or
// different reliability trade-offs need to tighten these back down.
func TestCluster_Defaults_PreservesExplicitOverrides(t *testing.T) {
	// Arrange — build a 1-node cluster with every tunable set to a
	// non-default value.
	dir := filepath.Join(t.TempDir(), "n1")
	store := storage.NewMemoryStore()
	registry := topic.NewRegistry()
	fsm := NewFSM(store, registry)
	var cl *Cluster
	nettest.WithFreshPorts(t, 1, func(addrs []string) error {
		var err error
		cl, err = New(Config{
			NodeID:                "n1",
			BindAddr:              addrs[0],
			DataDir:               dir,
			Peers:                 []Peer{{ID: "n1", Addr: addrs[0]}},
			Bootstrap:             true,
			HeartbeatTimeout:      500 * time.Millisecond,
			ElectionTimeout:       500 * time.Millisecond,
			LeaderLeaseTimeout:    250 * time.Millisecond,
			MaxAppendEntries:      128,
			LogStoreFsyncInterval: -1, // force synchronous fsync
		}, fsm)
		return err
	})
	t.Cleanup(func() { _ = cl.Close() })

	// Assert — every override survives to the resolved Config.
	if cl.cfg.HeartbeatTimeout != 500*time.Millisecond {
		t.Errorf("HeartbeatTimeout override not preserved: got %s", cl.cfg.HeartbeatTimeout)
	}
	if cl.cfg.MaxAppendEntries != 128 {
		t.Errorf("MaxAppendEntries override not preserved: got %d", cl.cfg.MaxAppendEntries)
	}
	if cl.cfg.LogStoreFsyncInterval != -1 {
		t.Errorf("LogStoreFsyncInterval override not preserved: got %s", cl.cfg.LogStoreFsyncInterval)
	}
}

func TestCluster_ThreeNodeReplicatesAppends(t *testing.T) {
	nodes := startCluster(t, 3)
	for _, n := range nodes {
		if err := n.cluster.WaitForLeader(5 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
	ldr := leader(t, nodes, 5*time.Second)

	// Create a topic via the FSM so partitions exist on every node.
	if _, err := ldr.cluster.Apply(context.Background(), EncodeCreateTopic(CreateTopicCommand{
		Name:           "events",
		PartitionCount: 1,
	})); err != nil {
		t.Fatal(err)
	}

	const records = 5
	for i := range records {
		// OffsetUnstamped: this test bypasses publishClustered (which
		// stamps the sentinel itself); without it the FSM's dedup
		// guard would treat the zero value as a real offset and skip
		// every record after the first.
		_, err := ldr.cluster.Apply(context.Background(), EncodeAppend(AppendCommand{
			Topic:     "events",
			Partition: 0,
			Offset:    OffsetUnstamped,
			Record: proto.Record{
				Key:   []byte{byte(i)},
				Value: []byte("payload"),
			},
		}))
		if err != nil {
			t.Fatal(err)
		}
	}

	// Every node's local store should now hold all 5 records on partition 0.
	deadline := time.Now().Add(5 * time.Second)
	for _, n := range nodes {
		var hw int64
		for time.Now().Before(deadline) {
			hw, _ = n.store.HighWater(context.Background(), proto.PartitionRef{Topic: "events", Index: 0})
			if hw == records {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if hw != records {
			t.Errorf("node %s high water = %d, want %d", n.id, hw, records)
		}
	}
}

func TestCluster_FollowerRejectsApply(t *testing.T) {
	nodes := startCluster(t, 3)
	for _, n := range nodes {
		if err := n.cluster.WaitForLeader(5 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
	var follower *node
	for _, n := range nodes {
		if !n.cluster.IsLeader() {
			follower = n
			break
		}
	}
	if follower == nil {
		t.Fatal("no follower found")
	}
	_, err := follower.cluster.Apply(context.Background(), EncodeCreateTopic(CreateTopicCommand{Name: "x", PartitionCount: 1}))
	if err == nil {
		t.Fatal("follower accepted Apply; expected error")
	}
}

// TestCluster_RemoveVoterShrinksMembership proves the leader's
// RemoveVoter call permanently drops a peer from the configuration:
// the remaining members no longer list it, and a new Apply still
// commits with the smaller quorum.
func TestCluster_RemoveVoterShrinksMembership(t *testing.T) {
	// Arrange — three-node cluster, leader identified.
	nodes := startCluster(t, 3)
	for _, n := range nodes {
		if err := n.cluster.WaitForLeader(5 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
	ldr := leader(t, nodes, 5*time.Second)

	// Pick a follower to evict.
	var victim *node
	for _, n := range nodes {
		if n != ldr {
			victim = n
			break
		}
	}
	if victim == nil {
		t.Fatal("no follower to evict")
	}

	// Act
	if err := ldr.cluster.RemoveVoter(victim.id); err != nil {
		t.Fatal(err)
	}

	// Wait briefly for the configuration change to commit.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		members := ldr.cluster.Members()
		if !containsID(members, victim.id) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Assert — membership shrunk and Apply still works.
	members := ldr.cluster.Members()
	if containsID(members, victim.id) {
		t.Fatalf("evicted node still in membership: %v", members)
	}
	if len(members) != 2 {
		t.Errorf("expected 2 voters after removal, got %d", len(members))
	}
	if _, err := ldr.cluster.Apply(context.Background(), EncodeCreateTopic(CreateTopicCommand{
		Name:           "post-evict",
		PartitionCount: 1,
	})); err != nil {
		t.Errorf("Apply after RemoveVoter failed: %v", err)
	}
}

func containsID(peers []Peer, id string) bool {
	for _, p := range peers {
		if p.ID == id {
			return true
		}
	}
	return false
}

// TestFSM_DedupGuardSkipsAlreadyAppliedOffsets proves the Stage 9
// milestone-2 dedup guard: when a CmdAppend carries an Offset at or
// below the local store's high-water, FSM.applyAppend skips the
// store.Append (the record is already present from a prior segment
// sync) but reports success so the Raft log advances. Without the
// guard, a fresh follower whose local store was bootstrapped via
// segment sync would double-apply records as Raft replays history.
//
// Three commands cover the regimes:
//
//	cmd.Offset < hw    → skip (already applied)
//	cmd.Offset == hw   → append (next expected)
//	cmd.Offset == OffsetUnstamped → append (milestone-1 path; leader
//	                     hasn't stamped, store assigns the offset)
func TestFSM_DedupGuardSkipsAlreadyAppliedOffsets(t *testing.T) {
	// Arrange — pre-populate the store with offsets 0..2 so high-water = 3.
	store := storage.NewMemoryStore()
	reg := topic.NewRegistry()
	fsm := NewFSM(store, reg)
	if r := fsm.Apply(&raft.Log{
		Data: EncodeCreateTopic(CreateTopicCommand{Name: "events", PartitionCount: 1}),
	}); r != nil {
		if err, ok := r.(error); ok {
			t.Fatal(err)
		}
	}
	pref := proto.PartitionRef{Topic: "events", Index: 0}
	for i := 0; i < 3; i++ {
		if _, err := store.Append(context.Background(), pref, proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	hw, _ := store.HighWater(context.Background(), pref)
	if hw != 3 {
		t.Fatalf("setup high-water: got %d, want 3", hw)
	}

	// Act 1 — Offset=1 is below high-water; skip the append.
	dup := fsm.Apply(&raft.Log{
		Data: EncodeAppend(AppendCommand{
			Topic: "events", Partition: 0, Offset: 1,
			Record: proto.Record{Value: []byte("dup")},
		}),
	})
	if err, ok := dup.(error); ok {
		t.Fatalf("dup apply errored: %v", err)
	}
	if hw, _ := store.HighWater(context.Background(), pref); hw != 3 {
		t.Errorf("after dup apply: got hw %d, want 3 (skip didn't fire)", hw)
	}

	// Act 2 — Offset=3 matches high-water (next expected); append.
	next := fsm.Apply(&raft.Log{
		Data: EncodeAppend(AppendCommand{
			Topic: "events", Partition: 0, Offset: 3,
			Record: proto.Record{Value: []byte("real")},
		}),
	})
	if err, ok := next.(error); ok {
		t.Fatalf("next apply errored: %v", err)
	}
	if hw, _ := store.HighWater(context.Background(), pref); hw != 4 {
		t.Errorf("after next apply: got hw %d, want 4", hw)
	}

	// Act 3 — OffsetUnstamped (milestone-1 path); append regardless of hw.
	legacy := fsm.Apply(&raft.Log{
		Data: EncodeAppend(AppendCommand{
			Topic: "events", Partition: 0, Offset: OffsetUnstamped,
			Record: proto.Record{Value: []byte("legacy")},
		}),
	})
	if err, ok := legacy.(error); ok {
		t.Fatalf("legacy apply errored: %v", err)
	}
	if hw, _ := store.HighWater(context.Background(), pref); hw != 5 {
		t.Errorf("after legacy apply: got hw %d, want 5", hw)
	}
}

// TestFSM_SnapshotRestoreRebuildsRegistry proves the FSM's snapshot
// payload captures every registered topic, and Restore on a fresh
// registry rebuilds the same view.
func TestFSM_SnapshotRestoreRebuildsRegistry(t *testing.T) {
	// Arrange — populate a registry through the FSM's Apply path.
	store := storage.NewMemoryStore()
	reg := topic.NewRegistry()
	fsm := NewFSM(store, reg)
	for _, name := range []string{"orders", "events", "shipments"} {
		if r := fsm.Apply(&raft.Log{
			Data: EncodeCreateTopic(CreateTopicCommand{Name: name, PartitionCount: 2}),
		}); r != nil {
			if err, ok := r.(error); ok {
				t.Fatalf("apply %s: %v", name, err)
			}
		}
	}

	// Act — snapshot, then restore into a fresh registry.
	snap, err := fsm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	sink := &memSink{}
	if err := snap.Persist(sink); err != nil {
		t.Fatal(err)
	}

	freshStore := storage.NewMemoryStore()
	freshReg := topic.NewRegistry()
	freshFSM := NewFSM(freshStore, freshReg)
	if err := freshFSM.Restore(io.NopCloser(bytes.NewReader(sink.bytes()))); err != nil {
		t.Fatal(err)
	}

	// Assert — every original topic is back.
	for _, name := range []string{"orders", "events", "shipments"} {
		n, err := freshReg.PartitionsFor(name)
		if err != nil {
			t.Errorf("topic %q missing after restore: %v", name, err)
			continue
		}
		if n != 2 {
			t.Errorf("topic %q partitions: got %d, want 2", name, n)
		}
	}
}

// memSink is a zero-config raft.SnapshotSink for tests.
type memSink struct {
	buf       []byte
	cancelled bool
	closed    bool
}

func (s *memSink) Write(p []byte) (int, error) {
	s.buf = append(s.buf, p...)
	return len(p), nil
}
func (s *memSink) Close() error  { s.closed = true; return nil }
func (s *memSink) Cancel() error { s.cancelled = true; return nil }
func (s *memSink) ID() string    { return "test-sink" }
func (s *memSink) bytes() []byte { return s.buf }

// raftTLSConfig builds a self-signed cert + matching tls.Config that
// works for both Listen and Dial against 127.0.0.1. Used to drive the
// TLS-on-Raft test without needing on-disk fixtures.
func raftTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "holocron-raft-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{
			x509.ExtKeyUsageServerAuth,
			x509.ExtKeyUsageClientAuth,
		},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	derBytes, err := x509.CreateCertificate(rand.Reader, template, template, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	cert := tls.Certificate{Certificate: [][]byte{derBytes}, PrivateKey: priv}
	parsed, err := x509.ParseCertificate(derBytes)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(parsed)
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
		ServerName:   "holocron-raft-test",
		MinVersion:   tls.VersionTLS12,
	}
}

// TestCluster_TLSTransport_BootstrapsWithTLS proves a single-node
// cluster wired up with a TLS Raft transport elects itself leader —
// confirming the TLS stream layer accepts inbound connections and the
// node can dial itself for things like leadership probes.
func TestCluster_TLSTransport_BootstrapsWithTLS(t *testing.T) {
	// Arrange
	dir := t.TempDir()
	store := storage.NewMemoryStore()
	registry := topic.NewRegistry()
	fsm := NewFSM(store, registry)

	var cl *Cluster
	nettest.WithFreshPorts(t, 1, func(addrs []string) error {
		var err error
		cl, err = New(Config{
			NodeID:    "tls-1",
			BindAddr:  addrs[0],
			DataDir:   dir,
			Peers:     []Peer{{ID: "tls-1", Addr: addrs[0]}},
			Bootstrap: true,
			TLSConfig: raftTLSConfig(t),
		}, fsm)
		return err
	})
	t.Cleanup(func() { _ = cl.Close() })

	// Act / Assert — 5 s budget matches the hardened-defaults
	// heartbeat/election timings documented at TestCluster_SingleNode…
	if err := cl.WaitForLeader(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if !cl.IsLeader() {
		t.Fatal("TLS-transport node failed to elect itself leader")
	}

	// And exercise the FSM through the TLS transport.
	if _, err := cl.Apply(context.Background(), EncodeCreateTopic(CreateTopicCommand{
		Name:           "events",
		PartitionCount: 1,
	})); err != nil {
		t.Fatalf("Apply over TLS transport failed: %v", err)
	}
	if _, err := registry.PartitionsFor("events"); err != nil {
		t.Errorf("topic missing after TLS Apply: %v", err)
	}
}

// recordingNotifier is a minimal AppendNotifier fake for the FSM
// tests. Thread-safe so a follower-style apply from another goroutine
// can be observed without racing the test's reads.
type recordingNotifier struct {
	mu    sync.Mutex
	calls []proto.PartitionRef
}

func (r *recordingNotifier) NotifyAppend(p proto.PartitionRef) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, p)
}

func (r *recordingNotifier) snapshot() []proto.PartitionRef {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]proto.PartitionRef, len(r.calls))
	copy(out, r.calls)
	return out
}

// TestFSM_AppendNotifierFiresOnSuccessfulApply proves the FSM wakes
// long-poll Fetch waiters on every successful applyAppend — the
// cluster-mode counterpart to Broker.Publish's local notify path.
// Without this, followers' long-poll Fetch falls back to the
// MaxWaitMs ceiling even though records have actually landed.
func TestFSM_AppendNotifierFiresOnSuccessfulApply(t *testing.T) {
	store := storage.NewMemoryStore()
	reg := topic.NewRegistry()
	fsm := NewFSM(store, reg)
	notifier := &recordingNotifier{}
	fsm.SetAppendNotifier(notifier)

	if r := fsm.Apply(&raft.Log{
		Data: EncodeCreateTopic(CreateTopicCommand{Name: "events", PartitionCount: 1}),
	}); r != nil {
		if err, ok := r.(error); ok {
			t.Fatal(err)
		}
	}
	// A CreateTopic apply must NOT fire the notifier — it's not a
	// record append.
	if got := notifier.snapshot(); len(got) != 0 {
		t.Fatalf("CreateTopic fired notifier: got %d calls", len(got))
	}

	pref := proto.PartitionRef{Topic: "events", Index: 0}
	for i := 0; i < 3; i++ {
		if r := fsm.Apply(&raft.Log{
			Data: EncodeAppend(AppendCommand{
				Topic: "events", Partition: 0, Offset: OffsetUnstamped,
				Record: proto.Record{Value: []byte{byte(i)}},
			}),
		}); r != nil {
			if err, ok := r.(error); ok {
				t.Fatalf("apply %d: %v", i, err)
			}
		}
	}
	got := notifier.snapshot()
	if len(got) != 3 {
		t.Fatalf("got %d notifier calls, want 3", len(got))
	}
	for i, p := range got {
		if p != pref {
			t.Errorf("call %d: got %v, want %v", i, p, pref)
		}
	}
}

// TestFSM_AppendNotifierSkipsDedupedApplies proves the notifier does
// NOT fire when applyAppend's dedup guard skips the append — no
// record landed, so there's nothing for a long-poll waiter to see.
func TestFSM_AppendNotifierSkipsDedupedApplies(t *testing.T) {
	store := storage.NewMemoryStore()
	reg := topic.NewRegistry()
	fsm := NewFSM(store, reg)
	notifier := &recordingNotifier{}
	fsm.SetAppendNotifier(notifier)

	if r := fsm.Apply(&raft.Log{
		Data: EncodeCreateTopic(CreateTopicCommand{Name: "events", PartitionCount: 1}),
	}); r != nil {
		if err, ok := r.(error); ok {
			t.Fatal(err)
		}
	}
	pref := proto.PartitionRef{Topic: "events", Index: 0}
	// Pre-seed offsets 0..2 so dedup guard skips Offset=1.
	for i := 0; i < 3; i++ {
		if _, err := store.Append(context.Background(), pref, proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	if r := fsm.Apply(&raft.Log{
		Data: EncodeAppend(AppendCommand{
			Topic: "events", Partition: 0, Offset: 1,
			Record: proto.Record{Value: []byte("dup")},
		}),
	}); r != nil {
		if err, ok := r.(error); ok {
			t.Fatalf("dup apply errored: %v", err)
		}
	}
	if got := notifier.snapshot(); len(got) != 0 {
		t.Fatalf("deduped apply fired notifier: got %d calls", len(got))
	}
}

// TestCluster_AppendBatch_AppliesAllRecordsInOrder proves one Raft
// log entry carrying N records lands on every node with the records
// in the submitted order. The point of CmdAppendBatch (#233) is to
// amortize the Raft propose/commit cost across the whole batch; this
// test proves the FSM-apply shape is equivalent to N sequential
// CmdAppend entries.
func TestCluster_AppendBatch_AppliesAllRecordsInOrder(t *testing.T) {
	nodes := startCluster(t, 3)
	for _, n := range nodes {
		if err := n.cluster.WaitForLeader(5 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
	ldr := leader(t, nodes, 5*time.Second)

	if _, err := ldr.cluster.Apply(context.Background(), EncodeCreateTopic(CreateTopicCommand{
		Name:           "events",
		PartitionCount: 1,
	})); err != nil {
		t.Fatal(err)
	}

	const n = 10
	records := make([]proto.Record, n)
	for i := range records {
		records[i] = proto.Record{
			Key:   []byte{byte(i)},
			Value: []byte(fmt.Sprintf("rec-%d", i)),
		}
	}
	if _, err := ldr.cluster.Apply(context.Background(), EncodeAppendBatch(AppendBatchCommand{
		Topic:      "events",
		Partition:  0,
		BaseOffset: OffsetUnstamped,
		Records:    records,
	})); err != nil {
		t.Fatal(err)
	}

	// Every node's local store now holds all N records in order.
	pref := proto.PartitionRef{Topic: "events", Index: 0}
	deadline := time.Now().Add(5 * time.Second)
	for _, nd := range nodes {
		var hw int64
		for time.Now().Before(deadline) {
			hw, _ = nd.store.HighWater(context.Background(), pref)
			if hw == n {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if hw != n {
			t.Errorf("node %s high water = %d, want %d", nd.id, hw, n)
			continue
		}
		recs, err := nd.store.Read(context.Background(), pref, 0, n)
		if err != nil {
			t.Fatalf("node %s Read: %v", nd.id, err)
		}
		if len(recs) != n {
			t.Fatalf("node %s Read returned %d records, want %d", nd.id, len(recs), n)
		}
		for i, got := range recs {
			if got.Offset != int64(i) {
				t.Errorf("node %s rec[%d].Offset = %d, want %d", nd.id, i, got.Offset, i)
			}
			if !bytes.Equal(got.Value, records[i].Value) {
				t.Errorf("node %s rec[%d].Value = %q, want %q", nd.id, i, got.Value, records[i].Value)
			}
		}
	}
}
