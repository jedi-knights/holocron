package cluster

import (
	"io"
	"sync"

	"github.com/hashicorp/raft"
)

// ApplyGate wraps a raft.FSM to buffer Apply calls during a
// stage-9 follower catch-up window. The lifecycle is:
//
//  1. Fresh follower joins, snapshot install hydrates the registry.
//  2. Caller invokes gate.StartSync() — subsequent Apply calls are
//     buffered in order instead of being forwarded to the inner FSM.
//  3. Caller runs SyncFromLeader to fill the local Store up to the
//     leader's high-water.
//  4. Caller invokes gate.FinishSync() — the gate drains the buffered
//     commands into the inner FSM, in Raft commit order, then
//     transitions to pass-through.
//
// Snapshot and Restore are forwarded unchanged — they capture or
// install the registry, which is orthogonal to the record-sync
// window the gate exists to serialize.
//
// Safe for concurrent Apply from Raft and StartSync / FinishSync
// from the cluster-lifecycle goroutine.
type ApplyGate struct {
	inner raft.FSM

	mu       sync.Mutex
	syncing  bool
	buffered []*raft.Log
}

// NewApplyGate returns a pass-through gate wrapping inner. Callers
// must invoke StartSync before any Apply they want buffered.
func NewApplyGate(inner raft.FSM) *ApplyGate {
	return &ApplyGate{inner: inner}
}

// StartSync begins buffering subsequent Apply calls. Idempotent:
// calling it while already syncing is a no-op.
func (g *ApplyGate) StartSync() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.syncing = true
}

// FinishSync drains the buffered commands into the inner FSM in the
// order they were received, then transitions to pass-through.
// Returns the first non-nil error produced by the inner Apply,
// draining stops at that point and any still-buffered commands are
// discarded. Idempotent: calling it when not syncing is a no-op.
func (g *ApplyGate) FinishSync() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.syncing {
		return nil
	}
	buffered := g.buffered
	g.buffered = nil
	g.syncing = false
	for _, rl := range buffered {
		if resp := g.inner.Apply(rl); resp != nil {
			if err, ok := resp.(error); ok {
				return err
			}
		}
	}
	return nil
}

// Apply implements raft.FSM. During syncing the command is appended
// to the in-memory buffer and nil is returned so Raft's follower
// progresses its applied-index. Outside syncing, the call forwards
// to the inner FSM.
//
// The nil return during buffering is safe because Raft only consumes
// Apply's return value on the leader (via raft.ApplyFuture.Response);
// on followers — which are the only nodes running in a sync window —
// it is ignored. If the follower crashes with a non-empty buffer the
// buffered records are lost, but on restart Raft replays those same
// log entries and the gate buffers them again, so the end state is
// equivalent.
func (g *ApplyGate) Apply(rl *raft.Log) any {
	g.mu.Lock()
	if g.syncing {
		g.buffered = append(g.buffered, rl)
		g.mu.Unlock()
		return nil
	}
	g.mu.Unlock()
	return g.inner.Apply(rl)
}

// Snapshot forwards to the inner FSM. Must not be called while the
// gate is syncing: Raft's snapshot/apply serialization keeps this
// true on followers in practice, but callers wiring the gate into
// the cluster lifecycle should not call Snapshot during the sync
// window.
func (g *ApplyGate) Snapshot() (raft.FSMSnapshot, error) {
	return g.inner.Snapshot()
}

// Restore forwards to the inner FSM.
func (g *ApplyGate) Restore(rc io.ReadCloser) error {
	return g.inner.Restore(rc)
}

// Buffered returns the number of commands currently buffered. For
// tests and operator metrics.
func (g *ApplyGate) Buffered() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.buffered)
}
