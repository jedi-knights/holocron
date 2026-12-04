package object

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"

	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// TopicPrefix is prepended to every bucket name to isolate object
// topics from ordinary data topics. object.CreateBucket("assets")
// owns the compacted topic "object.assets".
const TopicPrefix = "object."

// kindHeader classifies an object-store record: "meta" carries an
// ObjectInfo payload and "chunk" carries one chunk's bytes. The
// materializer and reader both switch on this header to keep the
// metadata index and the chunk-offset index separate.
const kindHeader = "holocron.object.kind"

// Record kinds. Stored in the kindHeader value.
const (
	kindMeta  = "meta"
	kindChunk = "chunk"
)

// DefaultChunkBytes is the MVP default chunk size (128 KiB) — same as
// NATS JetStream's object store default. Tunable per Put via
// WithChunkBytes.
const DefaultChunkBytes = 128 * 1024

// ErrObjectNotFound is returned by Get when the bucket has no
// metadata record for the requested name (either the object was
// never Put, or a Delete tombstoned it).
var ErrObjectNotFound = errors.New("object: not found")

// ObjectInfo describes one object. Size is the total payload byte
// count; ChunkCount is how many chunk records back it. Revision is
// the topic offset of the metadata record — equivalent to KV's
// revision.
type ObjectInfo struct {
	Name       string `json:"name"`
	Size       int64  `json:"size"`
	ChunkCount int32  `json:"chunk_count"`
	Revision   int64  `json:"-"`
}

// Manager owns bucket creation and lookup over any sdk.Transport.
// Cheap: the per-bucket Producer and materialization goroutine live
// on each Bucket returned.
type Manager struct {
	transport sdk.Transport
}

// New returns a Manager over the given Transport.
func New(t sdk.Transport) *Manager {
	return &Manager{transport: t}
}

// BucketOption configures bucket creation.
type BucketOption func(*bucketConfig)

type bucketConfig struct {
	partitionCount int32
}

// WithPartitionCount sets the partition count for a bucket (default 1).
// MVP materializer reads partition 0 only; multi-partition routing is
// a follow-up.
func WithPartitionCount(n int32) BucketOption {
	return func(c *bucketConfig) { c.partitionCount = n }
}

// CreateBucket creates a bucket backed by a compacted topic named
// object.<name>. Idempotent: returns an open handle whether the topic
// was just created or already existed.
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
		return nil, fmt.Errorf("object: create bucket %q: %w", name, err)
	}
	return m.OpenBucket(ctx, name)
}

// OpenBucket returns a handle to an existing bucket. Materialization
// is deferred until the first Get.
func (m *Manager) OpenBucket(_ context.Context, name string) (*Bucket, error) {
	topic := TopicPrefix + name
	producer, err := sdk.NewProducer(m.transport)
	if err != nil {
		return nil, fmt.Errorf("object: new producer for %q: %w", name, err)
	}
	return &Bucket{
		name:        name,
		topic:       topic,
		transport:   m.transport,
		producer:    producer,
		objects:     make(map[string]ObjectInfo),
		chunkOffset: make(map[string]int64),
	}, nil
}

// PutOption configures a single Put.
type PutOption func(*putConfig)

type putConfig struct {
	chunkBytes int
}

// WithChunkBytes overrides the per-Put chunk size (default
// DefaultChunkBytes). Must be positive.
func WithChunkBytes(n int) PutOption {
	return func(c *putConfig) {
		if n > 0 {
			c.chunkBytes = n
		}
	}
}

// Bucket is a handle to one object-store bucket.
type Bucket struct {
	name      string
	topic     string
	transport sdk.Transport
	producer  *sdk.Producer

	mu           sync.RWMutex
	closed       bool
	materialized bool
	objects      map[string]ObjectInfo // name -> ObjectInfo
	chunkOffset  map[string]int64      // "obj:<name>/<index>" -> topic offset
	watchers     []*Watcher
}

// Put streams reader into the bucket as a named object. Writes every
// chunk record first and the metadata record last: readers that see
// the metadata are guaranteed to find every chunk. Returns the
// finalized ObjectInfo with Revision set to the metadata record's
// offset.
func (b *Bucket) Put(ctx context.Context, name string, reader io.Reader, opts ...PutOption) (ObjectInfo, error) {
	b.mu.RLock()
	closed := b.closed
	b.mu.RUnlock()
	if closed {
		return ObjectInfo{}, ErrBucketClosed
	}

	cfg := putConfig{chunkBytes: DefaultChunkBytes}
	for _, o := range opts {
		o(&cfg)
	}

	part := proto.PartitionRef{Topic: b.topic, Index: 0}

	buf := make([]byte, cfg.chunkBytes)
	var chunkIndex int32
	var totalSize int64
	for {
		n, readErr := io.ReadFull(reader, buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			key := chunkKey(name, chunkIndex)
			if _, err := b.transport.Publish(ctx, part, proto.Record{
				Key:     []byte(key),
				Value:   chunk,
				Headers: []proto.Header{{Key: kindHeader, Value: []byte(kindChunk)}},
			}); err != nil {
				return ObjectInfo{}, fmt.Errorf("object: publish chunk %d of %q: %w", chunkIndex, name, err)
			}
			totalSize += int64(n)
			chunkIndex++
		}
		if readErr == io.EOF || readErr == io.ErrUnexpectedEOF {
			break
		}
		if readErr != nil {
			return ObjectInfo{}, fmt.Errorf("object: read %q: %w", name, readErr)
		}
	}

	info := ObjectInfo{Name: name, Size: totalSize, ChunkCount: chunkIndex}
	body, err := json.Marshal(info)
	if err != nil {
		return ObjectInfo{}, fmt.Errorf("object: marshal metadata for %q: %w", name, err)
	}
	rev, err := b.transport.Publish(ctx, part, proto.Record{
		Key:     []byte(metaKey(name)),
		Value:   body,
		Headers: []proto.Header{{Key: kindHeader, Value: []byte(kindMeta)}},
	})
	if err != nil {
		return ObjectInfo{}, fmt.Errorf("object: publish metadata for %q: %w", name, err)
	}
	info.Revision = rev
	return info, nil
}

// Get returns an io.ReadCloser that streams the named object's chunks
// back in order. Fails with ErrObjectNotFound when no live metadata
// record exists for the name.
func (b *Bucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	if err := b.ensureMaterialized(ctx); err != nil {
		return nil, err
	}
	b.mu.RLock()
	info, ok := b.objects[name]
	if !ok {
		b.mu.RUnlock()
		return nil, ErrObjectNotFound
	}
	offsets := make([]int64, info.ChunkCount)
	for i := int32(0); i < info.ChunkCount; i++ {
		off, found := b.chunkOffset[chunkKey(name, i)]
		if !found {
			b.mu.RUnlock()
			// Metadata saw ChunkCount but we're missing an offset
			// for one of them. Shouldn't happen in steady state;
			// treat as not-found so callers don't get a torn read.
			return nil, fmt.Errorf("object: chunk %d of %q missing from index", i, name)
		}
		offsets[i] = off
	}
	b.mu.RUnlock()

	return &chunkReader{
		ctx:       ctx,
		transport: b.transport,
		part:      proto.PartitionRef{Topic: b.topic, Index: 0},
		offsets:   offsets,
	}, nil
}

// Delete writes a metadata tombstone for name. The underlying chunk
// records remain on the topic until a future GC pass removes them
// (tracked as a follow-up — the metadata tombstone is enough for
// Get to return ErrObjectNotFound).
func (b *Bucket) Delete(ctx context.Context, name string) error {
	b.mu.RLock()
	closed := b.closed
	b.mu.RUnlock()
	if closed {
		return ErrBucketClosed
	}
	part := proto.PartitionRef{Topic: b.topic, Index: 0}
	_, err := b.transport.Publish(ctx, part, proto.Record{
		Key:     []byte(metaKey(name)),
		Value:   nil, // tombstone
		Headers: []proto.Header{{Key: kindHeader, Value: []byte(kindMeta)}},
	})
	if err != nil {
		return fmt.Errorf("object: delete %q: %w", name, err)
	}
	b.mu.Lock()
	delete(b.objects, name)
	b.mu.Unlock()
	return nil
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

// ErrBucketClosed is returned when an operation needs the bucket's
// underlying producer/transport but the bucket has been Closed.
var ErrBucketClosed = errors.New("object: bucket is closed")

// ensureMaterialized blocks the caller until the bucket's in-memory
// indexes reflect every record in the topic at the time this call
// was made. Idempotent — concurrent first-callers coalesce on the
// write lock.
func (b *Bucket) ensureMaterialized(ctx context.Context) error {
	b.mu.RLock()
	done := b.materialized
	b.mu.RUnlock()
	if done {
		return nil
	}
	part := proto.PartitionRef{Topic: b.topic, Index: 0}
	hwt, ok := b.transport.(highWaterTransport)
	if !ok {
		return errors.New("object: transport does not expose HighWater")
	}
	hw, err := hwt.HighWater(ctx, part)
	if err != nil {
		return fmt.Errorf("object: materialize HighWater: %w", err)
	}
	if hw == 0 {
		b.mu.Lock()
		b.materialized = true
		b.mu.Unlock()
		return nil
	}
	// Walk via Subscribe (batched reads with cursor termination at
	// the snapshotted HighWater). Fetch is used for chunk reads in
	// Get; materialization needs the full forward scan.
	consumer, err := sdk.NewConsumer(b.transport)
	if err != nil {
		return fmt.Errorf("object: materialize consumer: %w", err)
	}
	defer consumer.Close()
	if err := consumer.Assign(ctx, part, 0); err != nil {
		return fmt.Errorf("object: materialize assign: %w", err)
	}
	maxSeen := int64(-1)
	cap := hw*4 + 64
	for i := int64(0); i < cap && maxSeen < hw-1; i++ {
		recs, err := consumer.Poll(ctx, 128)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("object: materialize poll: %w", err)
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

// applyRecord mutates the materialized indexes from one topic record.
// Metadata records with nil Value are tombstones; chunk records are
// always non-nil.
func (b *Bucket) applyRecord(r proto.Record) {
	kind := headerValue(r.Headers, kindHeader)
	switch kind {
	case kindMeta:
		name := strings.TrimPrefix(string(r.Key), "obj:")
		b.mu.Lock()
		defer b.mu.Unlock()
		if r.Value == nil {
			delete(b.objects, name)
			return
		}
		var info ObjectInfo
		if err := json.Unmarshal(r.Value, &info); err != nil {
			// Corrupt metadata record — skip rather than fail the
			// whole materializer. Visible as a missing object on
			// Get; recoverable with a re-Put.
			return
		}
		info.Revision = r.Offset
		b.objects[name] = info
	case kindChunk:
		b.mu.Lock()
		b.chunkOffset[string(r.Key)] = r.Offset
		b.mu.Unlock()
	}
}

// headerValue returns the first value for the given key, or "" if the
// header is absent.
func headerValue(headers []proto.Header, key string) string {
	for _, h := range headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func metaKey(name string) string {
	return "obj:" + name
}

func chunkKey(name string, index int32) string {
	return "obj:" + name + "/" + strconv.Itoa(int(index))
}

// highWaterTransport mirrors sdk.HighWaterTransport without importing
// it (avoids a cycle). Both inproc and sdk/net satisfy it.
type highWaterTransport interface {
	HighWater(ctx context.Context, p proto.PartitionRef) (int64, error)
}

// chunkReader streams chunk record bodies in order via Fetch. Each
// Fetch returns exactly one chunk record.
type chunkReader struct {
	ctx       context.Context
	transport sdk.Transport
	part      proto.PartitionRef
	offsets   []int64

	cursor  int    // index into offsets
	pending []byte // leftover bytes from the current chunk
	err     error
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	for len(r.pending) == 0 {
		if r.cursor >= len(r.offsets) {
			r.err = io.EOF
			return 0, io.EOF
		}
		recs, err := r.transport.Fetch(r.ctx, r.part, r.offsets[r.cursor], 1)
		if err != nil {
			r.err = err
			return 0, err
		}
		if len(recs) == 0 {
			r.err = fmt.Errorf("object: chunk at offset %d missing from topic", r.offsets[r.cursor])
			return 0, r.err
		}
		r.pending = recs[0].Value
		r.cursor++
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}

func (r *chunkReader) Close() error {
	r.err = io.EOF
	r.pending = nil
	return nil
}
