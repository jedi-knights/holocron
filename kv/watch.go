package kv

import (
	"context"
	"errors"
	"sync"

	"github.com/jedi-knights/holocron/proto"
)

// Op identifies the kind of change a Watcher saw.
type Op int

const (
	// OpPut marks an update that wrote or overwrote a key.
	OpPut Op = iota + 1
	// OpDelete marks an update that tombstoned a key. Value is nil.
	OpDelete
)

// String returns a short human-readable name for the op, useful in
// test failures and debug logs.
func (o Op) String() string {
	switch o {
	case OpPut:
		return "Put"
	case OpDelete:
		return "Delete"
	default:
		return "Unknown"
	}
}

// Update is one change observed by a Watcher. Value is nil on OpDelete.
// Revision is the topic offset the broker assigned to the record —
// equivalent to the revision returned by Put/Delete.
type Update struct {
	Op       Op
	Key      string
	Value    []byte
	Revision int64
}

// ErrBucketClosed is returned when an operation needs the bucket's
// underlying producer/transport but the bucket has been Closed.
var ErrBucketClosed = errors.New("kv: bucket is closed")

// watchChanCap bounds how many updates a watcher can buffer before
// drops kick in. Chosen deliberately small — the point is to protect
// the bucket from a slow watcher, not to serve as a general queue.
// Callers wanting lossless delivery should drain Updates promptly.
const watchChanCap = 64

// Watcher streams per-key changes to the bucket from the point in
// time Watch() was called. Updates arrive in broker offset order;
// each update is applied to the bucket's cache before it emits, so a
// Get in the same goroutine as the Updates receive sees the change.
type Watcher struct {
	updates chan Update
	cancel  context.CancelFunc

	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup
}

// Updates returns the channel the watcher emits on. The channel closes
// after Watcher.Close or Bucket.Close.
func (w *Watcher) Updates() <-chan Update {
	return w.updates
}

// Close stops the watcher's underlying subscription and closes the
// Updates channel. Idempotent — safe to call more than once and safe
// to call from the same goroutine draining Updates (Close signals
// shutdown; the goroutine that drains will see the channel close).
func (w *Watcher) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	w.cancel()
	w.mu.Unlock()
	w.wg.Wait()
	return nil
}

// Watch subscribes to all future updates on the bucket, starting at
// the current HighWater. Writes made before Watch() returns are not
// replayed — use Bucket.Refresh beforehand (or alongside) to seed
// state, then Watch for ongoing changes.
//
// Each returned *Watcher owns its own broker Subscribe goroutine;
// one bucket may have many watchers. All of them apply their observed
// updates to the bucket's cache, so Gets stay fresh regardless of
// which watcher is being drained.
//
// Backpressure: the Updates channel is buffered (cap 64). A watcher
// that falls behind drops newer updates silently (the MVP has no
// overrun signal yet — Bucket.Refresh resyncs the full map after a
// suspected drop). Callers wanting lossless delivery must drain
// Updates promptly.
func (b *Bucket) Watch(ctx context.Context) (*Watcher, error) {
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return nil, ErrBucketClosed
	}
	b.mu.RUnlock()

	ref := proto.PartitionRef{Topic: b.topic, Index: 0}
	hwt, ok := b.transport.(highWaterTransport)
	if !ok {
		return nil, errors.New("kv: transport does not expose HighWater")
	}
	hw, err := hwt.HighWater(ctx, ref)
	if err != nil {
		return nil, err
	}

	// Subscribe uses a child context so Watcher.Close can cancel it
	// independently of the parent ctx; otherwise a Close before the
	// caller's ctx expires would leak the pump.
	subCtx, cancel := context.WithCancel(ctx)
	recs, _, err := b.transport.Subscribe(subCtx, ref, hw)
	if err != nil {
		cancel()
		return nil, err
	}

	w := &Watcher{
		updates: make(chan Update, watchChanCap),
		cancel:  cancel,
	}
	w.wg.Add(1)
	go w.run(recs, b)

	b.registerWatcher(w)
	return w, nil
}

// run is the watcher's fan-out goroutine. It applies each record to
// the bucket cache first, then attempts a non-blocking send on the
// buffered Updates channel. On overflow it drops silently — overrun
// detection is a known follow-up.
func (w *Watcher) run(recs <-chan proto.Record, b *Bucket) {
	defer w.wg.Done()
	defer close(w.updates)
	for r := range recs {
		b.applyRecord(r)

		upd := Update{
			Op:       OpPut,
			Key:      string(r.Key),
			Value:    append([]byte(nil), r.Value...),
			Revision: r.Offset,
		}
		if r.Value == nil {
			upd.Op = OpDelete
			upd.Value = nil
		}

		select {
		case w.updates <- upd:
		default:
			// Buffer full — drop. Caller must Refresh to resync.
		}
	}
}

// highWaterTransport mirrors sdk.HighWaterTransport without importing
// it (avoids a dependency cycle). The inproc transport we use for the
// MVP satisfies both.
type highWaterTransport interface {
	HighWater(ctx context.Context, p proto.PartitionRef) (int64, error)
}
