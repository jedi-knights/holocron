package cluster

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/jedi-knights/holocron/broker/internal/metrics"
	"github.com/jedi-knights/holocron/broker/internal/nettest"
	"github.com/jedi-knights/holocron/broker/internal/storage"
	"github.com/jedi-knights/holocron/broker/internal/topic"
	"github.com/jedi-knights/holocron/proto"
)

// startClusterWithStores is startCluster with caller-supplied Store
// implementations. Used to inject the fault-injecting wrapper so the
// disk-fault test can toggle one node's write path. The inner store
// may be anything satisfying storage.Store — the fault-injection
// behaviour is layered on by the caller (wrap with newFaultStore).
//
// Each node gets its own metrics.Registry wired into the FSM so
// follower-side apply errors surface via holocron_fsm_apply_errors_total.
// The returned metrics slice is in parallel to nodes: metrics[i] is
// the registry for nodes[i].
func startClusterWithStores(t *testing.T, stores []*faultStore) ([]*node, []*metrics.Registry) {
	t.Helper()
	n := len(stores)
	nodes := make([]*node, n)
	regs := make([]*metrics.Registry, n)
	nettest.WithFreshPorts(t, n, func(addrs []string) error {
		peers := make([]Peer, n)
		for i := range n {
			peers[i] = Peer{ID: fmt.Sprintf("n%d", i+1), Addr: addrs[i]}
		}
		clear(nodes)
		for i := range n {
			dir := filepath.Join(t.TempDir(), peers[i].ID)
			registry := topic.NewRegistry()
			fsm := NewFSM(stores[i], registry)
			regs[i] = metrics.New()
			fsm.SetMetrics(regs[i])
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
					if built != nil {
						_ = built.cluster.Close()
					}
				}
				clear(nodes)
				return err
			}
			// node.store is typed as *storage.MemoryStore for the existing
			// test helpers (verifyContiguousKeys reads from it directly).
			// The faultStore wraps a MemoryStore inside, so expose the
			// inner handle on node.store — reads bypass the fault gate
			// (which only blocks writes) and go straight to the backing
			// memory so test assertions are deterministic.
			inner, ok := stores[i].inner.(*storage.MemoryStore)
			if !ok {
				t.Fatalf("startClusterWithStores: fault wrapper %d does not wrap a *storage.MemoryStore", i)
			}
			nodes[i] = &node{
				id:      peers[i].ID,
				dir:     dir,
				store:   inner,
				regsity: registry,
				cluster: cl,
			}
		}
		return nil
	})
	t.Cleanup(func() {
		for _, n := range nodes {
			_ = n.cluster.Close()
		}
	})
	return nodes, regs
}

// faultStore wraps a storage.Store with a toggleable error gate on
// the write path. When FailWrites() is set, Append / AppendAt / Sync
// all return errFaultInjected; the read path (Read, HighWater,
// DeleteTopic, Close) continues to pass through. Models the classic
// disk-full shape where writes error cleanly but previously-stored
// data remains readable.
//
// Scope note: the FSM currently drops Append errors silently (see
// applyAppend in fsm.go — returned errors are not retried, nor is
// the raft log marked for repair). That means a fault-injected
// follower will develop store-level gaps that persist across the
// nemesis window. The disk-fault test asserts cluster-level
// stall-tolerance only — the invariant "all nodes converge" would
// legitimately fail here and signal a different design gap (FSM
// repair semantics), not a Jepsen invariant violation.

var errFaultInjected = errors.New("jepsen: injected storage fault")

type faultStore struct {
	inner      storage.Store
	failWrites atomic.Bool
}

func newFaultStore(inner storage.Store) *faultStore {
	return &faultStore{inner: inner}
}

// FailWrites toggles write-path fault injection. When true, every
// Append / AppendAt / Sync returns errFaultInjected without touching
// the underlying store.
func (f *faultStore) FailWrites(v bool) { f.failWrites.Store(v) }

func (f *faultStore) Append(ctx context.Context, p proto.PartitionRef, r proto.Record) (int64, error) {
	if f.failWrites.Load() {
		return 0, errFaultInjected
	}
	return f.inner.Append(ctx, p, r)
}

func (f *faultStore) AppendAt(ctx context.Context, p proto.PartitionRef, expectedOffset int64, r proto.Record) (int64, error) {
	if f.failWrites.Load() {
		return 0, errFaultInjected
	}
	return f.inner.AppendAt(ctx, p, expectedOffset, r)
}

func (f *faultStore) Read(ctx context.Context, p proto.PartitionRef, fromOffset int64, maxRecords int) ([]proto.Record, error) {
	return f.inner.Read(ctx, p, fromOffset, maxRecords)
}

func (f *faultStore) HighWater(ctx context.Context, p proto.PartitionRef) (int64, error) {
	return f.inner.HighWater(ctx, p)
}

func (f *faultStore) Sync(ctx context.Context, p proto.PartitionRef) error {
	if f.failWrites.Load() {
		return errFaultInjected
	}
	return f.inner.Sync(ctx, p)
}

func (f *faultStore) DeleteTopic(ctx context.Context, topic string) error {
	return f.inner.DeleteTopic(ctx, topic)
}

func (f *faultStore) Close() error { return f.inner.Close() }
