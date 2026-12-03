package cluster_test

import (
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/hashicorp/raft"

	"github.com/jedi-knights/holocron/broker/internal/cluster"
)

// Exercises the stage-9 ApplyGate primitive. The gate wraps a
// raft.FSM and buffers Apply calls during a sync window so a fresh
// follower can fill its local Store via SyncFromLeader before the
// Raft Apply stream touches it.

func TestApplyGate_PassThroughWhenNotSyncing(t *testing.T) {
	// Arrange
	fake := &fakeFSM{}
	gate := cluster.NewApplyGate(fake)

	// Act
	_ = gate.Apply(&raft.Log{Data: []byte("a")})
	_ = gate.Apply(&raft.Log{Data: []byte("b")})

	// Assert
	if got := fake.applyCount(); got != 2 {
		t.Errorf("inner Apply count: got %d, want 2", got)
	}
	if n := gate.Buffered(); n != 0 {
		t.Errorf("Buffered: got %d, want 0", n)
	}
}

func TestApplyGate_BuffersDuringSync(t *testing.T) {
	// Arrange
	fake := &fakeFSM{}
	gate := cluster.NewApplyGate(fake)
	gate.StartSync()

	// Act
	_ = gate.Apply(&raft.Log{Data: []byte("a")})
	_ = gate.Apply(&raft.Log{Data: []byte("b")})
	_ = gate.Apply(&raft.Log{Data: []byte("c")})

	// Assert: nothing reaches the inner FSM yet.
	if got := fake.applyCount(); got != 0 {
		t.Errorf("inner Apply count during sync: got %d, want 0", got)
	}
	if n := gate.Buffered(); n != 3 {
		t.Errorf("Buffered: got %d, want 3", n)
	}
}

func TestApplyGate_FinishSyncDrainsInOrder(t *testing.T) {
	// Arrange
	fake := &fakeFSM{}
	gate := cluster.NewApplyGate(fake)
	gate.StartSync()
	_ = gate.Apply(&raft.Log{Data: []byte("a")})
	_ = gate.Apply(&raft.Log{Data: []byte("b")})
	_ = gate.Apply(&raft.Log{Data: []byte("c")})

	// Act
	if err := gate.FinishSync(); err != nil {
		t.Fatalf("FinishSync: %v", err)
	}

	// Assert: every buffered command reached the inner FSM in order.
	if got := fake.applyCount(); got != 3 {
		t.Errorf("inner Apply count: got %d, want 3", got)
	}
	gotOrder := string(fake.at(0)) + string(fake.at(1)) + string(fake.at(2))
	if gotOrder != "abc" {
		t.Errorf("drain order: got %q, want %q", gotOrder, "abc")
	}
	if n := gate.Buffered(); n != 0 {
		t.Errorf("Buffered after drain: got %d, want 0", n)
	}
}

func TestApplyGate_PassesThroughAfterFinishSync(t *testing.T) {
	// Arrange
	fake := &fakeFSM{}
	gate := cluster.NewApplyGate(fake)
	gate.StartSync()
	if err := gate.FinishSync(); err != nil {
		t.Fatalf("FinishSync (empty): %v", err)
	}

	// Act
	_ = gate.Apply(&raft.Log{Data: []byte("x")})

	// Assert: the post-sync command reaches the inner FSM directly.
	if got := fake.applyCount(); got != 1 {
		t.Errorf("inner Apply count: got %d, want 1", got)
	}
}

func TestApplyGate_DrainStopsOnFirstError(t *testing.T) {
	// Arrange
	sentinel := errors.New("inner-fsm boom")
	fake := &fakeFSM{errAfter: 1, errValue: sentinel}
	gate := cluster.NewApplyGate(fake)
	gate.StartSync()
	_ = gate.Apply(&raft.Log{Data: []byte("a")}) // ok
	_ = gate.Apply(&raft.Log{Data: []byte("b")}) // errors
	_ = gate.Apply(&raft.Log{Data: []byte("c")}) // discarded

	// Act
	err := gate.FinishSync()

	// Assert
	if !errors.Is(err, sentinel) {
		t.Errorf("FinishSync error: got %v, want sentinel", err)
	}
	if got := fake.applyCount(); got != 2 {
		t.Errorf("inner Apply count: got %d, want 2 (stopped at error)", got)
	}
}

func TestApplyGate_SnapshotForwards(t *testing.T) {
	// Arrange
	fake := &fakeFSM{snap: &fakeSnapshot{}}
	gate := cluster.NewApplyGate(fake)

	// Act
	snap, err := gate.Snapshot()

	// Assert
	if err != nil || snap == nil {
		t.Fatalf("Snapshot: %v, %v", snap, err)
	}
	if fake.snapCalls != 1 {
		t.Errorf("inner Snapshot calls: got %d, want 1", fake.snapCalls)
	}
}

// --- test doubles ---

type fakeFSM struct {
	mu        sync.Mutex
	received  [][]byte
	errAfter  int   // number of successful applies before returning errValue
	errValue  error // non-nil to inject
	snap      raft.FSMSnapshot
	snapCalls int
}

func (f *fakeFSM) Apply(rl *raft.Log) any {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.received = append(f.received, append([]byte(nil), rl.Data...))
	if f.errValue != nil && len(f.received) > f.errAfter {
		return f.errValue
	}
	return nil
}

func (f *fakeFSM) applyCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.received)
}

func (f *fakeFSM) at(i int) []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.received[i]
}

func (f *fakeFSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.snapCalls++
	return f.snap, nil
}

func (f *fakeFSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	return nil
}

type fakeSnapshot struct{}

func (fakeSnapshot) Persist(_ raft.SnapshotSink) error { return nil }
func (fakeSnapshot) Release()                          {}
