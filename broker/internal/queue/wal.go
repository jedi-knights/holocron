package queue

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fxamacker/cbor/v2"

	"github.com/jedi-knights/holocron/proto"
)

// walOp identifies the kind of state transition recorded in the WAL.
// Values are stable on disk — never renumber. ADR-0010: "append-only
// CBOR records in a sibling .queue directory per topic."
type walOp uint8

const (
	// walOpQueueCreated records the CreateQueue call that birthed
	// the queue plus its configuration (visibility timeout, max
	// delivery count, DLQ name). Exactly one of these per queue,
	// written as the first record.
	walOpQueueCreated walOp = 1

	// walOpPublished records one Publish — the message body plus
	// the target queue name. Replayed as an append to pending.
	walOpPublished walOp = 2

	// walOpDelivered records Consume handing a message to a
	// consumer. Carries the delivery ID, consumer name, deadline,
	// and cumulative delivery count — enough for replay to put the
	// delivery back in the inflight map with the right state.
	walOpDelivered walOp = 3

	// walOpAcked records an Ack. On replay the delivery leaves the
	// inflight map.
	walOpAcked walOp = 4

	// walOpNacked records a Nack. On replay the record returns to
	// pending with its delivery count preserved.
	walOpNacked walOp = 5

	// walOpDeadLettered records a cap-triggered DLQ route. On
	// replay the record is appended to the DLQ's pending list.
	walOpDeadLettered walOp = 6
)

// walRecord is the on-disk wire shape for every WAL entry. It is a
// flat union — only fields relevant to the Op are populated. Field
// names are two-letter CBOR tags so the on-disk size stays compact;
// never rename a tag, since that is a format break.
type walRecord struct {
	Op                walOp         `cbor:"op"`
	Queue             string        `cbor:"q,omitempty"`
	VisibilityTimeout time.Duration `cbor:"vt,omitempty"`
	MaxDeliveryCount  int32         `cbor:"mdc,omitempty"`
	DeadLetterQueue   string        `cbor:"dlq,omitempty"`
	// Key, Value, and Timestamp carry the proto.Record on
	// walOpPublished and walOpDeadLettered (since DLQ records
	// are the body re-materialized on the DLQ's pending list).
	Key       []byte `cbor:"k,omitempty"`
	Value     []byte `cbor:"v,omitempty"`
	Timestamp int64  `cbor:"ts,omitempty"`
	// VisibleAt carries the WithDelay visibility instant on
	// walOpPublished. Zero means "deliver immediately" — the
	// pre-delay behavior, so old WAL files replay unchanged.
	VisibleAt time.Time `cbor:"va,omitempty"`
	// Headers carries proto.Record.Headers. Omitted when the
	// record has none, so a WAL written before this field existed
	// replays unchanged (and decodes to a record with no headers,
	// which is what it had).
	//
	// Stored as walHeader rather than proto.Header so the CBOR
	// keys stay as short as the rest of this struct's; proto is
	// not given cbor tags for one storage backend's benefit.
	Headers []walHeader `cbor:"h,omitempty"`
	// Group carries the message group on walOpPublished and
	// walOpDelivered. Empty means ungrouped — the pre-affinity
	// behavior, so old WAL files replay unchanged. Losing this on
	// recovery would silently downgrade an ordered queue to an
	// unordered one, which is why it is persisted rather than
	// reconstructed.
	Group string `cbor:"g,omitempty"`
	// DeliveryID + Consumer + DeadlineAt + DeliveryCount carry the
	// Delivery on walOpDelivered.
	DeliveryID    DeliveryID `cbor:"id,omitempty"`
	Consumer      string     `cbor:"c,omitempty"`
	DeadlineAt    time.Time  `cbor:"d,omitempty"`
	DeliveryCount int32      `cbor:"dc,omitempty"`
}

// WAL is the write-ahead-log interface the Manager appends to on every
// state transition. Two implementations: file-backed (FileWAL) for
// production + tests that want to exercise the disk path, and nullWAL
// for callers that opted out of persistence.
//
// Implementations are expected to be safe for concurrent use from the
// Manager's mu-protected code paths (i.e. serial from the Manager's
// point of view). Append is called under the Manager's mutex, so the
// WAL need not take its own.
type WAL interface {
	// Append writes one state-transition record. Returns any I/O
	// error the caller should surface to its own caller — the
	// Manager propagates to its public method so callers see the
	// failure rather than silent state loss.
	Append(r walRecord) error

	// Sync flushes buffered writes to stable storage. Called at
	// the end of every state-transition method so an ack is
	// durable by the time Ack returns to the caller.
	Sync() error

	// Close releases resources. Idempotent.
	Close() error
}

// nullWAL discards every write. Used when the Manager was constructed
// without WithStorageDir — the in-memory path stays fast and tests
// that don't exercise persistence don't pay for a real file.
type nullWAL struct{}

func (nullWAL) Append(walRecord) error { return nil }
func (nullWAL) Sync() error            { return nil }
func (nullWAL) Close() error           { return nil }

// FileWAL writes CBOR-encoded walRecords to a file. Each record is
// framed as a 4-byte big-endian length prefix + CBOR payload — simple,
// unambiguous, and torn-tail recoverable (a short final frame is
// detected and truncated on replay).
//
// Not goroutine-safe; callers (the Manager) serialize via their own
// mutex.
type FileWAL struct {
	f   *os.File
	w   *bufio.Writer
	enc cbor.EncMode
}

// cborEncMode is a package-shared EncMode so FileWAL does not rebuild
// one per instance. CoreDetEncOptions emits canonical CBOR per RFC 8949
// §4.2.1 — deterministic bytes for identical input, which helps with
// fixture tests and future wire-format diffs.
var cborEncMode cbor.EncMode

func init() {
	em, err := cbor.CoreDetEncOptions().EncMode()
	if err != nil {
		panic(fmt.Sprintf("queue: build CBOR EncMode: %v", err))
	}
	cborEncMode = em
}

// NewFileWAL opens (or creates) the WAL file for a queue. dir is the
// per-Manager storage directory; name is the queue name. The file is
// opened O_APPEND so writes are atomic on POSIX for the usual 4 KiB
// record size range.
func NewFileWAL(dir, name string) (*FileWAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("queue: create wal dir: %w", err)
	}
	path := walPath(dir, name)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("queue: open wal %s: %w", path, err)
	}
	return &FileWAL{f: f, w: bufio.NewWriter(f), enc: cborEncMode}, nil
}

// walPath builds the on-disk path for a queue's WAL. Queue names may
// contain characters unsafe in file names (dots, slashes if the
// reserved-prefix rule ever changes); escape by percent-encoding the
// name's byte representation. For slice 4 only dots and slashes are
// expected in reserved prefixes; the sanitisation is forward-looking.
func walPath(dir, name string) string {
	return filepath.Join(dir, escapeQueueName(name)+".queue.log")
}

// escapeQueueName replaces path-unsafe bytes with %xx. Minimal: covers
// '/' (reserved-prefix compat) and '\\' (Windows). Other bytes are
// kept as-is because queue names are short + ASCII in practice.
func escapeQueueName(name string) string {
	var b strings.Builder
	b.Grow(len(name))
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c == '/' || c == '\\' {
			fmt.Fprintf(&b, "%%%02x", c)
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

// Append encodes r as CBOR and writes it to the underlying file with
// a 4-byte length prefix.
func (w *FileWAL) Append(r walRecord) error {
	body, err := w.enc.Marshal(r)
	if err != nil {
		return fmt.Errorf("queue wal: encode: %w", err)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(body)))
	if _, err := w.w.Write(hdr[:]); err != nil {
		return fmt.Errorf("queue wal: write header: %w", err)
	}
	if _, err := w.w.Write(body); err != nil {
		return fmt.Errorf("queue wal: write body: %w", err)
	}
	return nil
}

// Sync flushes the bufio.Writer and fsyncs the underlying file.
func (w *FileWAL) Sync() error {
	if err := w.w.Flush(); err != nil {
		return fmt.Errorf("queue wal: flush: %w", err)
	}
	return w.f.Sync()
}

// Close flushes and closes the underlying file. Idempotent.
func (w *FileWAL) Close() error {
	if w.f == nil {
		return nil
	}
	flushErr := w.w.Flush()
	closeErr := w.f.Close()
	w.f = nil
	w.w = nil
	if flushErr != nil {
		return flushErr
	}
	return closeErr
}

// errTornFrame signals that the WAL ended mid-record (process died
// between the length header and the body, or between any two bytes of
// the body). The replay path truncates at the start of the torn
// record and continues with the state recovered up to that point.
var errTornFrame = errors.New("queue wal: torn frame")

// ReplayFile reads every CBOR-framed record from the WAL at path and
// calls apply for each. Truncates a torn trailing frame if detected.
// Returns the number of records applied and the first apply error (if
// any) — the caller is responsible for deciding whether to continue
// after an apply failure.
func ReplayFile(path string, apply func(walRecord) error) (int, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("queue wal: open for replay: %w", err)
	}
	defer f.Close()
	r := bufio.NewReader(f)
	var pos int64
	var count int
	for {
		var hdr [4]byte
		n, err := io.ReadFull(r, hdr[:])
		if err == io.EOF {
			break
		}
		if err == io.ErrUnexpectedEOF {
			// Torn header; truncate from pos.
			if err := f.Truncate(pos); err != nil {
				return count, fmt.Errorf("queue wal: truncate torn header: %w", err)
			}
			return count, nil
		}
		if err != nil {
			return count, fmt.Errorf("queue wal: read header: %w", err)
		}
		length := binary.BigEndian.Uint32(hdr[:])
		if length == 0 || length > maxWALRecord {
			return count, fmt.Errorf("queue wal: bad record length %d at pos %d", length, pos)
		}
		body := make([]byte, length)
		if _, err := io.ReadFull(r, body); err != nil {
			if err == io.ErrUnexpectedEOF {
				// Torn body; truncate.
				if err := f.Truncate(pos); err != nil {
					return count, fmt.Errorf("queue wal: truncate torn body: %w", err)
				}
				return count, nil
			}
			return count, fmt.Errorf("queue wal: read body: %w", err)
		}
		var rec walRecord
		if err := cbor.Unmarshal(body, &rec); err != nil {
			return count, fmt.Errorf("queue wal: decode at pos %d: %w", pos, err)
		}
		if err := apply(rec); err != nil {
			return count, err
		}
		count++
		pos += int64(n) + int64(length)
	}
	return count, nil
}

// maxWALRecord caps the on-disk size of a single WAL record. 16 MiB
// matches Holocron's segment-level record cap so a message that fits
// the log fits the queue WAL. Bigger would indicate corruption; the
// replay path surfaces that as a decoding error rather than
// attempting a giant allocation.
const maxWALRecord = 16 * 1024 * 1024

// snapshotWAL rewrites the WAL as a fresh file whose contents are a
// compact representation of the supplied state — one QueueCreated
// record, one Published per pending record, one Delivered per
// inflight. Called by Manager.Close for its simple compaction form.
//
// The write is atomic via temp-file + rename, so a crash mid-snapshot
// leaves the old WAL intact.
func snapshotWAL(dir, name string, q *queueState) error {
	path := walPath(dir, name)
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("queue wal: snapshot open tmp: %w", err)
	}
	w := bufio.NewWriter(f)
	write := func(r walRecord) error {
		body, err := cborEncMode.Marshal(r)
		if err != nil {
			return err
		}
		var hdr [4]byte
		binary.BigEndian.PutUint32(hdr[:], uint32(len(body)))
		if _, err := w.Write(hdr[:]); err != nil {
			return err
		}
		_, err = w.Write(body)
		return err
	}
	if err := write(walRecord{
		Op:                walOpQueueCreated,
		Queue:             q.name,
		VisibilityTimeout: q.visibilityTimeout,
		MaxDeliveryCount:  q.maxDeliveryCount,
		DeadLetterQueue:   q.deadLetterQueue,
	}); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("queue wal: snapshot queue-created: %w", err)
	}
	for _, pr := range q.pending {
		rec := walRecord{
			Op:            walOpPublished,
			Queue:         q.name,
			Key:           pr.record.Key,
			Value:         pr.record.Value,
			Timestamp:     pr.record.Timestamp,
			DeliveryCount: pr.deliveries,
			Headers:       headersToWAL(pr.record.Headers),
		}
		if err := write(rec); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return fmt.Errorf("queue wal: snapshot published: %w", err)
		}
	}
	for _, g := range q.groupOrder {
		gs, ok := q.groups[g]
		if !ok {
			continue
		}
		for _, pr := range gs.pending {
			if err := write(walRecord{
				Op:            walOpPublished,
				Queue:         q.name,
				Key:           pr.record.Key,
				Value:         pr.record.Value,
				Timestamp:     pr.record.Timestamp,
				DeliveryCount: pr.deliveries,
				Group:         g,
				Headers:       headersToWAL(pr.record.Headers),
			}); err != nil {
				_ = f.Close()
				_ = os.Remove(tmp)
				return fmt.Errorf("queue wal: snapshot grouped published: %w", err)
			}
		}
	}
	for _, dr := range q.delayed {
		if err := write(walRecord{
			Op:            walOpPublished,
			Queue:         q.name,
			Key:           dr.record.Key,
			Value:         dr.record.Value,
			Timestamp:     dr.record.Timestamp,
			DeliveryCount: dr.deliveries,
			VisibleAt:     dr.visibleAt,
			Headers:       headersToWAL(dr.record.Headers),
			Group:         dr.group,
		}); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return fmt.Errorf("queue wal: snapshot delayed: %w", err)
		}
	}
	for _, d := range q.inflight {
		// For snapshot we rewrite inflight as "published then delivered"
		// so replay reconstructs the exact state without needing a
		// standalone "inflight" record kind.
		if err := write(walRecord{
			Op:            walOpPublished,
			Queue:         q.name,
			Key:           d.Record.Key,
			Value:         d.Record.Value,
			Timestamp:     d.Record.Timestamp,
			DeliveryCount: d.DeliveryCount - 1,
			Headers:       headersToWAL(d.Record.Headers),
			Group:         d.MessageGroup,
		}); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return fmt.Errorf("queue wal: snapshot published for inflight: %w", err)
		}
		if err := write(walRecord{
			Op:            walOpDelivered,
			Queue:         q.name,
			DeliveryID:    d.ID,
			Consumer:      d.Consumer,
			DeadlineAt:    d.DeadlineAt,
			DeliveryCount: d.DeliveryCount,
			Group:         d.MessageGroup,
		}); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return fmt.Errorf("queue wal: snapshot delivered: %w", err)
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("queue wal: snapshot flush: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("queue wal: snapshot sync: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("queue wal: snapshot close: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("queue wal: snapshot rename: %w", err)
	}
	return nil
}

// walHeader is the WAL's compact form of proto.Header.
type walHeader struct {
	Key   string `cbor:"k"`
	Value []byte `cbor:"v,omitempty"`
}

// headersToWAL converts record headers into their WAL form. Returns
// nil for an empty input so the cbor omitempty tag elides the field
// entirely, keeping header-less records byte-identical to what a
// pre-headers broker wrote.
func headersToWAL(hs []proto.Header) []walHeader {
	if len(hs) == 0 {
		return nil
	}
	out := make([]walHeader, len(hs))
	for i, h := range hs {
		out[i] = walHeader{Key: h.Key, Value: h.Value}
	}
	return out
}

// headersToProto inverts headersToWAL.
func headersToProto(hs []walHeader) []proto.Header {
	if len(hs) == 0 {
		return nil
	}
	out := make([]proto.Header, len(hs))
	for i, h := range hs {
		out[i] = proto.Header{Key: h.Key, Value: h.Value}
	}
	return out
}

// recordToProto materializes a WAL Published record back into a
// proto.Record for in-memory state reconstruction.
func (r walRecord) recordToProto() proto.Record {
	return proto.Record{
		Key:       r.Key,
		Value:     r.Value,
		Timestamp: r.Timestamp,
		Headers:   headersToProto(r.Headers),
	}
}

// walMutex is a package-level mutex used only by tests that want to
// assert on serialized WAL writes. Not referenced by production code.
var walMutex sync.Mutex //nolint:unused — exported for symmetry with planned concurrency extensions
