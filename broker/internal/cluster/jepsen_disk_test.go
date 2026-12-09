package cluster

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/nettest"
	"github.com/jedi-knights/holocron/broker/internal/storage"
	"github.com/jedi-knights/holocron/broker/internal/topic"
)

// Disk-backed cluster harness for the rolling-restart and disk-fault
// nemeses. Each node writes to a per-node storage.FileStore plus a
// per-node raft BoltDB directory under `dir`, so state survives a
// node.cluster.Close() + reopenNode cycle. The in-memory harness
// (startCluster) loses record state on Close, so this is a distinct
// shape layered on the same cluster package.

// diskNode is a disk-backed node whose addr and dir are stable across
// close + reopen cycles. The cluster handle is the thing that gets
// recreated on restart.
type diskNode struct {
	id       string
	addr     string
	dir      string
	storeDir string
	peers    []Peer
	fsm      *FSM
	store    *storage.FileStore
	registry *topic.Registry
	cluster  *Cluster
}

// startDiskCluster boots n disk-backed nodes. Unlike startCluster, the
// per-node data directory (raft BoltDB + storage.FileStore) is
// explicitly tracked so reopenNode can resurrect a closed node from
// the same disk state.
func startDiskCluster(t *testing.T, n int) []*diskNode {
	t.Helper()
	root := t.TempDir()
	var nodes []*diskNode
	nettest.WithFreshPorts(t, n, func(addrs []string) error {
		peers := make([]Peer, n)
		for i := range n {
			peers[i] = Peer{ID: fmt.Sprintf("n%d", i+1), Addr: addrs[i]}
		}
		nodes = make([]*diskNode, 0, n)
		for i := range n {
			dir := filepath.Join(root, peers[i].ID)
			storeDir := filepath.Join(dir, "storage")
			store, err := storage.NewFileStore(storeDir)
			if err != nil {
				t.Fatalf("new file store %s: %v", peers[i].ID, err)
			}
			registry := topic.NewRegistry()
			fsm := NewFSM(store, registry)
			cl, err := New(Config{
				NodeID:    peers[i].ID,
				BindAddr:  addrs[i],
				DataDir:   dir,
				Peers:     peers,
				Bootstrap: i == 0,
			}, fsm)
			if err != nil {
				// Leave nothing running: this may be retried.
				for _, built := range nodes {
					_ = built.cluster.Close()
				}
				nodes = nil
				return err
			}
			nodes = append(nodes, &diskNode{
				id:       peers[i].ID,
				addr:     addrs[i],
				dir:      dir,
				storeDir: storeDir,
				peers:    peers,
				fsm:      fsm,
				store:    store,
				registry: registry,
				cluster:  cl,
			})
		}
		return nil
	})
	t.Cleanup(func() {
		for _, n := range nodes {
			if n.cluster != nil {
				_ = n.cluster.Close()
			}
			_ = n.store.Close()
		}
	})
	return nodes
}

// reopenDiskNode closes and recreates a disk-backed node in place,
// reusing the same data directory and storage directory. Post-reopen
// the raft handle is replaced on the diskNode; the store and
// registry are also replaced (a fresh FileStore reads the existing
// files on first partition access; a fresh registry is rebuilt by
// raft log replay through the FSM).
//
// Depends on the FSM dedup guard — replayed Append commands with
// stamped offsets at or below the local store's high-water get
// skipped without re-appending. OffsetUnstamped commands would
// duplicate records on replay, so rolling-restart tests must stamp.
func reopenDiskNode(t *testing.T, n *diskNode) {
	t.Helper()
	// The caller is responsible for having already called
	// n.cluster.Close(). Also close the store so the file handles can
	// be reopened cleanly.
	_ = n.store.Close()

	store, err := storage.NewFileStore(n.storeDir)
	if err != nil {
		t.Fatalf("reopen file store %s: %v", n.id, err)
	}
	registry := topic.NewRegistry()
	fsm := NewFSM(store, registry)
	cl, err := New(Config{
		NodeID: n.id,
		// Reopen does NOT bootstrap — the peer set is already
		// persisted in the local raft log, and bootstrap on a
		// non-fresh node errors (raft.ErrCantBootstrap) which we'd
		// otherwise mask.
		BindAddr:  n.addr,
		DataDir:   n.dir,
		Peers:     n.peers,
		Bootstrap: false,
	}, fsm)
	if err != nil {
		t.Fatalf("reopen cluster %s: %v", n.id, err)
	}
	n.store = store
	n.registry = registry
	n.fsm = fsm
	n.cluster = cl
}

// leaderDisk is leader() for diskNodes. Scans n.cluster.IsLeader()
// across the slice until one is found or the timeout expires.
func leaderDisk(t *testing.T, nodes []*diskNode, timeout time.Duration) *diskNode {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			if n.cluster != nil && n.cluster.IsLeader() {
				return n
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no leader among %d disk nodes within %s", len(nodes), timeout)
	return nil
}
