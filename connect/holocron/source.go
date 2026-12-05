package holocron

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sync"

	"github.com/jedi-knights/holocron/connect"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// SourceConfig configures a mirror source. The connector dials Addr,
// subscribes to SourceTopic, and emits each record for the Connect
// worker to publish into TargetTopic on the local cluster.
type SourceConfig struct {
	// Name identifies the connector + the offset namespace in the
	// Connect worker's store.
	Name string
	// Addr is the remote broker's network address, e.g. "host:7070".
	Addr string
	// Credential authenticates the mirror against the remote broker.
	// Zero value means anonymous handshake.
	Credential sdk.Credential
	// TLSConfig configures TLS for the remote dial. Nil means
	// plain TCP (the broker must also be listening without
	// embed.WithTLS). Clients that need a custom CA pool or a
	// mutual-TLS client cert pass it here.
	TLSConfig *tls.Config
	// SourceTopic is the topic to read from on the remote cluster.
	SourceTopic string
	// TargetTopic is the topic the Connect worker publishes to on the
	// local cluster. Defaults to SourceTopic when empty so mirroring
	// "events" → "events" is the zero-config shape.
	TargetTopic string
	// PollMax caps how many records one Poll call drains from the
	// Consumer. Default 256. Smaller values trade throughput for
	// commit granularity under the Connect worker.
	PollMax int
}

// Source is a connect.SourceConnector that mirrors a Holocron topic
// from a remote cluster into the local worker's publish stream.
type Source struct {
	cfg SourceConfig

	// tasks is populated when the Worker calls Tasks(); Lag() reads
	// through the slice to aggregate per-partition progress. Guarded
	// by mu so Lag() races with a re-registration cleanly.
	mu    sync.Mutex
	tasks []*sourceTask
}

// NewSource returns a mirror Source with the supplied config.
func NewSource(cfg SourceConfig) *Source { return &Source{cfg: cfg} }

// Name implements connect.SourceConnector.
func (s *Source) Name() string { return s.cfg.Name }

// dialOptions returns the holocronnet.Dial options for the source
// config — credential + optional TLS. Shared by the probe dial in
// Tasks() and the per-task Init() dial via dialOptionsFor.
func (s *Source) dialOptions() []holocronnet.Option { return dialOptionsFor(s.cfg) }

// dialOptionsFor builds Dial options from a SourceConfig; exposed as
// a package helper so sourceTask.Init can call it without a back-
// reference to Source.
func dialOptionsFor(cfg SourceConfig) []holocronnet.Option {
	opts := []holocronnet.Option{holocronnet.WithCredential(cfg.Credential)}
	if cfg.TLSConfig != nil {
		opts = append(opts, holocronnet.WithTLS(cfg.TLSConfig))
	}
	return opts
}

// LagReport is one partition's mirror progress: how far the task has
// read against the remote's current high-water. Lag is
// remote.HighWater - LastOffset - 1, clamped at zero.
//
// Note: this is source-side lag (what the SourceTask has *delivered*
// to the Connect worker). The worker still has to publish them to
// the destination. For end-to-end lag, pair with the worker's Stats
// — but in steady state the two track closely because the worker's
// publish backlog is bounded.
type LagReport struct {
	Partition  int32 // remote partition index
	RemoteHW   int64 // next-to-be-appended offset on the source
	LastOffset int64 // last offset this task delivered (-1 before first)
	Lag        int64 // RemoteHW - LastOffset - 1 (clamped to >= 0)
}

// Lag queries the remote broker for current high-water on every
// partition the running tasks own and returns per-partition lag
// snapshots. Safe to call concurrently with Poll; returns an error
// if no tasks have been constructed yet.
//
// Callers (typically operational tooling — see
// `holocronctl mirror start --stats-interval`) should call this on
// a timer, not inside a hot loop; each call issues one HighWater
// RPC per partition.
func (s *Source) Lag(ctx context.Context) ([]LagReport, error) {
	s.mu.Lock()
	tasks := append([]*sourceTask(nil), s.tasks...)
	s.mu.Unlock()
	if len(tasks) == 0 {
		return nil, errors.New("holocron mirror: no tasks constructed; call Source.Tasks first")
	}
	var reports []LagReport
	for _, t := range tasks {
		tr := t.transport()
		if tr == nil {
			continue // task not initialized or already closed
		}
		for _, p := range t.ownedPartitions() {
			ref := proto.PartitionRef{Topic: s.cfg.SourceTopic, Index: p}
			hw, err := tr.HighWater(ctx, ref)
			if err != nil {
				return reports, fmt.Errorf("holocron mirror: HighWater %s/%d: %w", s.cfg.SourceTopic, p, err)
			}
			last := t.lastDeliveredOffset(p)
			lag := hw - last - 1
			if lag < 0 {
				lag = 0
			}
			reports = append(reports, LagReport{
				Partition:  p,
				RemoteHW:   hw,
				LastOffset: last,
				Lag:        lag,
			})
		}
	}
	return reports, nil
}

// Tasks implements connect.SourceConnector. One task per partition
// on the remote topic (capped at maxTasks). Fewer tasks than
// partitions is supported by striping partitions across the returned
// tasks — partition P goes to task P % len(tasks).
func (s *Source) Tasks(maxTasks int) ([]connect.SourceTask, error) {
	if s.cfg.Name == "" {
		return nil, errors.New("holocron mirror: Name is required")
	}
	if s.cfg.Addr == "" {
		return nil, errors.New("holocron mirror: Addr is required")
	}
	if s.cfg.SourceTopic == "" {
		return nil, errors.New("holocron mirror: SourceTopic is required")
	}
	if maxTasks <= 0 {
		return nil, errors.New("holocron mirror: maxTasks must be > 0")
	}

	// Dial the remote broker once to resolve partition count, then
	// close the probe connection. Each task will dial its own.
	probe, err := holocronnet.Dial(s.cfg.Addr, s.dialOptions()...)
	if err != nil {
		return nil, fmt.Errorf("holocron mirror: probe dial: %w", err)
	}
	n, err := probe.PartitionsFor(context.Background(), s.cfg.SourceTopic)
	_ = probe.Close()
	if err != nil {
		return nil, fmt.Errorf("holocron mirror: partitions for %q: %w", s.cfg.SourceTopic, err)
	}
	if n <= 0 {
		return nil, fmt.Errorf("holocron mirror: remote topic %q has 0 partitions", s.cfg.SourceTopic)
	}

	numTasks := int(n)
	if numTasks > maxTasks {
		numTasks = maxTasks
	}
	tasks := make([]connect.SourceTask, numTasks)
	built := make([]*sourceTask, numTasks)
	for i := 0; i < numTasks; i++ {
		owned := partitionsOwnedBy(int32(i), int32(numTasks), n)
		t := &sourceTask{
			cfg:        s.cfg,
			partitions: owned,
		}
		tasks[i] = t
		built[i] = t
	}
	// Stash the concrete tasks so Lag() can reach them without
	// requiring the caller to thread them back through the Connect
	// framework.
	s.mu.Lock()
	s.tasks = built
	s.mu.Unlock()
	return tasks, nil
}

// partitionsOwnedBy returns the partitions assigned to task index
// `taskID` out of `numTasks` total, over a source with `n`
// partitions. Striping by modulo spreads consecutive partitions
// across tasks evenly; it's the same rule the group coordinator
// uses for round-robin assignment.
func partitionsOwnedBy(taskID, numTasks, n int32) []int32 {
	var owned []int32
	for p := int32(0); p < n; p++ {
		if p%numTasks == taskID {
			owned = append(owned, p)
		}
	}
	return owned
}

// sourceTask holds one Consumer against the remote cluster, Assigned
// to every partition this task owns. Poll drains the Consumer and
// emits SourceRecords stamped with the remote partition + offset so
// a restart resumes from the last published position.
type sourceTask struct {
	cfg        SourceConfig
	partitions []int32

	mu         sync.Mutex
	tr         *holocronnet.Transport
	consumer   *sdk.Consumer
	closed     bool
	lastOffset map[int32]int64 // partition → highest offset delivered to the worker
}

// transport returns the task's current holocronnet.Transport under
// lock, or nil if the task hasn't been initialized or has closed.
// Safe to call from Source.Lag concurrently with Poll.
func (t *sourceTask) transport() *holocronnet.Transport {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.tr
}

// ownedPartitions returns a snapshot of the partitions this task
// is Assigned to. The slice is immutable after Tasks(), but
// returning a copy keeps the discipline consistent.
func (t *sourceTask) ownedPartitions() []int32 {
	return append([]int32(nil), t.partitions...)
}

// lastDeliveredOffset returns the highest offset this task has
// emitted for a given partition, or -1 before the first Poll
// delivered a record for that partition.
func (t *sourceTask) lastDeliveredOffset(p int32) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.lastOffset == nil {
		return -1
	}
	if off, ok := t.lastOffset[p]; ok {
		return off
	}
	return -1
}

// recordDeliveredLocked bumps lastOffset for every partition in the
// polled batch. Caller must NOT hold t.mu — this method does.
func (t *sourceTask) recordDelivered(polled []sdk.PolledRecord) {
	if len(polled) == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.lastOffset == nil {
		t.lastOffset = make(map[int32]int64, len(t.partitions))
	}
	for _, pr := range polled {
		p := pr.Partition.Index
		if pr.Record.Offset > t.lastOffset[p] {
			t.lastOffset[p] = pr.Record.Offset
		}
	}
}

func (t *sourceTask) Init(ctx context.Context, storedOffsets []map[string]any) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	tr, err := holocronnet.Dial(t.cfg.Addr, dialOptionsFor(t.cfg)...)
	if err != nil {
		return fmt.Errorf("holocron mirror: dial %s: %w", t.cfg.Addr, err)
	}
	consumer, err := sdk.NewConsumer(tr)
	if err != nil {
		_ = tr.Close()
		return fmt.Errorf("holocron mirror: NewConsumer: %w", err)
	}
	t.tr = tr
	t.consumer = consumer

	// Resume: for each partition this task owns, take the highest
	// stored offset and Assign at that offset + 1. The Connect
	// worker's offset store feeds back whatever SourceOffsets we
	// stamped on previously-published records.
	resumeAt := make(map[int32]int64, len(t.partitions))
	for _, p := range t.partitions {
		resumeAt[p] = 0
	}
	for _, off := range storedOffsets {
		p, pok := readInt32(off, "partition")
		o, ook := readInt64(off, "offset")
		if !pok || !ook {
			continue
		}
		if _, owned := resumeAt[p]; !owned {
			continue
		}
		if o+1 > resumeAt[p] {
			resumeAt[p] = o + 1
		}
	}
	for _, p := range t.partitions {
		ref := proto.PartitionRef{Topic: t.cfg.SourceTopic, Index: p}
		if err := consumer.Assign(ctx, ref, resumeAt[p]); err != nil {
			_ = consumer.Close()
			_ = tr.Close()
			t.consumer = nil
			t.tr = nil
			return fmt.Errorf("holocron mirror: Assign %s/%d at %d: %w",
				t.cfg.SourceTopic, p, resumeAt[p], err)
		}
	}
	return nil
}

func (t *sourceTask) Poll(ctx context.Context) ([]connect.SourceRecord, error) {
	t.mu.Lock()
	consumer := t.consumer
	t.mu.Unlock()
	if consumer == nil {
		return nil, errors.New("holocron mirror: task not initialized")
	}
	maxRecords := t.cfg.PollMax
	if maxRecords <= 0 {
		maxRecords = 256
	}

	polled, err := consumer.PollMeta(ctx, maxRecords)
	if err != nil {
		// Context errors are expected shutdowns — don't surface to
		// the worker's error channel.
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, nil
		}
		return nil, err
	}

	target := t.cfg.TargetTopic
	if target == "" {
		target = t.cfg.SourceTopic
	}
	out := make([]connect.SourceRecord, 0, len(polled))
	for _, pr := range polled {
		out = append(out, connect.SourceRecord{
			Topic:   target,
			Key:     pr.Record.Key,
			Value:   pr.Record.Value,
			Headers: pr.Record.Headers,
			SourceOffset: map[string]any{
				"partition": pr.Partition.Index,
				"offset":    pr.Record.Offset,
			},
		})
	}
	t.recordDelivered(polled)
	return out, nil
}

// Commit is a no-op: the Connect worker persists each record's
// SourceOffset after it publishes. On restart Init reads those and
// resumes. The remote Consumer doesn't need a group commit — the
// mirror runs with Assign, not Subscribe.
func (t *sourceTask) Commit(_ context.Context, _ []connect.SourceRecord) error {
	return nil
}

func (t *sourceTask) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	t.closed = true
	var firstErr error
	if t.consumer != nil {
		if err := t.consumer.Close(); err != nil {
			firstErr = err
		}
		t.consumer = nil
	}
	if t.tr != nil {
		if err := t.tr.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		t.tr = nil
	}
	return firstErr
}

// readInt32 coerces the "partition" offset field through JSON's
// float64-roundtrip. Different offset stores round-trip through
// different encoders; be tolerant of both.
func readInt32(m map[string]any, key string) (int32, bool) {
	switch v := m[key].(type) {
	case int32:
		return v, true
	case int:
		return int32(v), true
	case int64:
		return int32(v), true
	case float64:
		return int32(v), true
	}
	return 0, false
}

func readInt64(m map[string]any, key string) (int64, bool) {
	switch v := m[key].(type) {
	case int64:
		return v, true
	case int:
		return int64(v), true
	case int32:
		return int64(v), true
	case float64:
		return int64(v), true
	}
	return 0, false
}
