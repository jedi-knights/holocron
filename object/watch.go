package object

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"

	"github.com/jedi-knights/holocron/proto"
)

// Op identifies the kind of change a Watcher saw. Chunk records are
// never surfaced as Op values — they update the bucket's chunk-offset
// index silently, and only the metadata record (which commits the
// object atomically) produces an Update event.
type Op int

const (
	// OpPut marks an update that wrote or overwrote an object.
	// Update.Info is the parsed ObjectInfo.
	OpPut Op = iota + 1
	// OpDelete marks an update that tombstoned an object.
	// Update.Info is the zero-value ObjectInfo (only Name + Revision
	// are meaningful).
	OpDelete
)

// String returns a short human-readable name for the op.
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

// Update is one metadata-record change observed by a Watcher. Chunk
// writes do not produce Updates — Put emits exactly one Update (the
// terminating metadata record), regardless of chunk count.
type Update struct {
	Op       Op
	Name     string
	Info     ObjectInfo // zero-value on OpDelete
	Revision int64      // offset of the metadata record on the topic
}

// watchChanCap bounds how many updates a watcher can buffer before
// drops kick in. Chosen deliberately small — the point is to protect
// the bucket from a slow watcher, not to serve as a general queue.
// Callers wanting lossless delivery should drain Updates promptly.
const watchChanCap = 64

// Watcher streams object-level changes from the point in time Watch()
// was called. Chunk records are applied to the bucket's cache silently
// so that a Get in the same goroutine as the Updates receive sees any
// newly-arrived object immediately. See the package doc comment for
// the freshness model.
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
// Updates channel. Idempotent.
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

// Watch subscribes to all future object-level changes on the bucket,
// starting at the current HighWater. Writes made before Watch()
// returns are not replayed — use Refresh (follow-up) to materialize
// history alongside a forward Watch.
//
// Each Watcher owns its own broker Subscribe goroutine; one bucket
// may have many watchers. All of them apply the records they observe
// to the bucket's cache (both metadata and chunk-offset maps), so
// Gets stay fresh regardless of which watcher is being drained.
//
// Backpressure: the Updates channel is buffered (cap 64). A watcher
// that falls behind drops newer updates silently in this MVP — call
// Refresh after a suspected drop to resync the index. Overrun
// signaling is a known follow-up.
func (b *Bucket) Watch(ctx context.Context) (*Watcher, error) {
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return nil, ErrBucketClosed
	}
	b.mu.RUnlock()

	part := proto.PartitionRef{Topic: b.topic, Index: 0}
	hwt, ok := b.transport.(highWaterTransport)
	if !ok {
		return nil, errors.New("object: transport does not expose HighWater")
	}
	hw, err := hwt.HighWater(ctx, part)
	if err != nil {
		return nil, err
	}

	subCtx, cancel := context.WithCancel(ctx)
	recs, _, err := b.transport.Subscribe(subCtx, part, hw)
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

// run is the watcher's fan-out goroutine. Every record is first
// applied to the bucket cache (so chunk-offset updates stay durable
// across restarts of the materializer). Only metadata records surface
// as user-visible Update events.
func (w *Watcher) run(recs <-chan proto.Record, b *Bucket) {
	defer w.wg.Done()
	defer close(w.updates)

	for r := range recs {
		// Apply to cache first — subsequent Gets from any goroutine
		// see the change by the time this Update emits.
		b.applyRecord(r)

		// Only metadata records produce Updates. Chunk writes update
		// the chunk-offset index silently inside applyRecord above.
		if headerValue(r.Headers, kindHeader) != kindMeta {
			continue
		}

		name := strings.TrimPrefix(string(r.Key), "obj:")
		upd := Update{
			Op:       OpPut,
			Name:     name,
			Revision: r.Offset,
		}
		if r.Value == nil {
			upd.Op = OpDelete
		} else {
			var info ObjectInfo
			if err := json.Unmarshal(r.Value, &info); err != nil {
				// Corrupt metadata record — skip the emit. The cache
				// apply above already short-circuited on the same
				// error, so state stays consistent.
				continue
			}
			info.Revision = r.Offset
			upd.Info = info
		}

		select {
		case w.updates <- upd:
		default:
			// Buffer full — drop. Caller must Refresh to resync.
		}
	}
}

// registerWatcher records w so Bucket.Close can tear it down. Called
// by Watch after the watcher's goroutine is running.
func (b *Bucket) registerWatcher(w *Watcher) {
	b.mu.Lock()
	b.watchers = append(b.watchers, w)
	b.mu.Unlock()
}
