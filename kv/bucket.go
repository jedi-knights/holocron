package kv

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// TopicPrefix is prepended to every bucket name to isolate KV topics
// from ordinary data topics. kv.CreateBucket("config") owns the
// compacted topic "kv.config".
const TopicPrefix = "kv."

// Manager owns KV-bucket creation and lookup over any sdk.Transport —
// in-process via broker.Transport() or over the wire via sdk/net.Dial.
// Manager itself is cheap: the real work (the Producer, the
// materialization Consumer, the Watch goroutines) lives on each
// Bucket returned.
type Manager struct {
	transport sdk.Transport
}

// New returns a Manager over the given Transport. Both inproc and
// sdk/net transports satisfy the surface the Manager needs
// (CreateTopic + Producer/Consumer wiring + HighWaterTransport).
func New(t sdk.Transport) *Manager {
	return &Manager{transport: t}
}

// BucketOption configures bucket creation.
type BucketOption func(*bucketConfig)

type bucketConfig struct {
	partitionCount int32
}

// WithPartitionCount sets the partition count for a bucket (default 1).
// NB: the MVP materializer reads from partition 0 only; multi-partition
// routing is a follow-up.
func WithPartitionCount(n int32) BucketOption {
	return func(c *bucketConfig) { c.partitionCount = n }
}

// CreateBucket creates a bucket backed by a compacted topic named
// kv.<name>. Idempotent: returns an open handle whether the topic
// already existed or was just created.
func (m *Manager) CreateBucket(ctx context.Context, name string, opts ...BucketOption) (*Bucket, error) {
	cfg := bucketConfig{partitionCount: 1}
	for _, o := range opts {
		o(&cfg)
	}
	topic := TopicPrefix + name
	err := m.transport.CreateTopic(ctx, sdk.TopicSpec{
		Name:           topic,
		PartitionCount: cfg.partitionCount,
		Compacted:      true,
	})
	if err != nil && !errors.Is(err, sdk.ErrTopicExists) {
		return nil, fmt.Errorf("kv: create bucket %q: %w", name, err)
	}
	return m.OpenBucket(ctx, name)
}

// OpenBucket returns a handle to an existing bucket. The bucket is
// not materialized until the first Get call.
func (m *Manager) OpenBucket(_ context.Context, name string) (*Bucket, error) {
	topic := TopicPrefix + name
	producer, err := sdk.NewProducer(m.transport)
	if err != nil {
		return nil, fmt.Errorf("kv: new producer for %q: %w", name, err)
	}
	return &Bucket{
		name:      name,
		topic:     topic,
		transport: m.transport,
		producer:  producer,
		entries:   make(map[string]entry),
	}, nil
}

// Bucket is a handle to one KV bucket.
type Bucket struct {
	name      string
	topic     string
	transport sdk.Transport
	producer  *sdk.Producer

	mu           sync.RWMutex
	closed       bool
	materialized bool
	entries      map[string]entry
	watchers     []*Watcher
}

type entry struct {
	value    []byte
	revision int64
}

// Put writes key=value and returns the revision (the topic offset the
// broker assigned to the record).
func (b *Bucket) Put(ctx context.Context, key string, value []byte) (int64, error) {
	rev, err := b.producer.Send(ctx, b.topic, proto.Record{
		Key:   []byte(key),
		Value: value,
	})
	if err != nil {
		return 0, fmt.Errorf("kv: put %q: %w", key, err)
	}
	stored := append([]byte(nil), value...)
	b.mu.Lock()
	b.entries[key] = entry{value: stored, revision: rev}
	b.mu.Unlock()
	return rev, nil
}

// Delete removes key via a tombstone record (nil Value). Returns the
// revision assigned to the tombstone.
func (b *Bucket) Delete(ctx context.Context, key string) (int64, error) {
	rev, err := b.producer.Send(ctx, b.topic, proto.Record{Key: []byte(key), Value: nil})
	if err != nil {
		return 0, fmt.Errorf("kv: delete %q: %w", key, err)
	}
	b.mu.Lock()
	delete(b.entries, key)
	b.mu.Unlock()
	return rev, nil
}

// Get returns the value and revision for key. On first call blocks to
// materialize the bucket from offset 0 up to the current HighWater;
// subsequent calls serve from the in-memory map.
//
// Freshness: once materialized, the map is only updated by this
// Bucket's own Puts and Deletes. Writes made through another handle
// (same process) or another process are not visible until Refresh
// is called. Live watch-based freshness is a follow-up.
func (b *Bucket) Get(ctx context.Context, key string) (value []byte, revision int64, found bool, err error) {
	if err := b.ensureMaterialized(ctx); err != nil {
		return nil, 0, false, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	e, ok := b.entries[key]
	if !ok {
		return nil, 0, false, nil
	}
	out := make([]byte, len(e.value))
	copy(out, e.value)
	return out, e.revision, true, nil
}

// Refresh re-materializes the bucket from offset 0 to the current
// HighWater. Use after another writer has produced to the bucket to
// pick up the external changes.
func (b *Bucket) Refresh(ctx context.Context) error {
	b.mu.Lock()
	b.materialized = false
	b.entries = make(map[string]entry)
	b.mu.Unlock()
	return b.ensureMaterialized(ctx)
}

// Close stops every active Watcher on this bucket and releases the
// underlying producer. Pending async Puts drain before Close returns.
// Idempotent: a second Close is a no-op.
func (b *Bucket) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	watchers := b.watchers
	b.watchers = nil
	b.mu.Unlock()
	for _, w := range watchers {
		_ = w.Close()
	}
	return b.producer.Close()
}

// registerWatcher records w so Bucket.Close can tear it down. Called
// by Watch after the watcher's goroutine is running.
func (b *Bucket) registerWatcher(w *Watcher) {
	b.mu.Lock()
	b.watchers = append(b.watchers, w)
	b.mu.Unlock()
}

// ensureMaterialized blocks the caller until the bucket's in-memory
// map reflects every record in the topic at the time this call was
// made. Idempotent — concurrent first-callers coalesce on the lock.
//
// The materialization loop tolerates the known consumer-pump quirk
// where records can be re-delivered after a compacted offset gap:
// map writes are idempotent, and the "did we reach the HighWater we
// snapshotted" check terminates the loop deterministically.
func (b *Bucket) ensureMaterialized(ctx context.Context) error {
	b.mu.RLock()
	done := b.materialized
	b.mu.RUnlock()
	if done {
		return nil
	}
	ref := proto.PartitionRef{Topic: b.topic, Index: 0}
	hwt, ok := b.transport.(sdk.HighWaterTransport)
	if !ok {
		return errors.New("kv: transport does not expose HighWater")
	}
	hw, err := hwt.HighWater(ctx, ref)
	if err != nil {
		return fmt.Errorf("kv: materialize HighWater: %w", err)
	}
	if hw == 0 {
		b.mu.Lock()
		b.materialized = true
		b.mu.Unlock()
		return nil
	}
	consumer, err := sdk.NewConsumer(b.transport)
	if err != nil {
		return fmt.Errorf("kv: materialize consumer: %w", err)
	}
	defer consumer.Close()
	if err := consumer.Assign(ctx, ref, 0); err != nil {
		return fmt.Errorf("kv: materialize assign: %w", err)
	}
	// Collect records until we've seen one at offset >= hw-1. Caps the
	// loop at a conservative multiple of hw to defend against the
	// consumer-pump replay bug never terminating on pathological
	// inputs.
	maxSeen := int64(-1)
	cap := hw*4 + 64
	for i := int64(0); i < cap && maxSeen < hw-1; i++ {
		recs, err := consumer.Poll(ctx, 128)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("kv: materialize poll: %w", err)
		}
		if len(recs) == 0 {
			break
		}
		for _, r := range recs {
			if r.Offset > maxSeen {
				maxSeen = r.Offset
			}
			b.applyRecord(r)
		}
	}
	b.mu.Lock()
	b.materialized = true
	b.mu.Unlock()
	return nil
}

func (b *Bucket) applyRecord(r proto.Record) {
	key := string(r.Key)
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.Value == nil {
		delete(b.entries, key)
		return
	}
	b.entries[key] = entry{
		value:    append([]byte(nil), r.Value...),
		revision: r.Offset,
	}
}
