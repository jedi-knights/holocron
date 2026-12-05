package holocron

import (
	"context"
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
}

// NewSource returns a mirror Source with the supplied config.
func NewSource(cfg SourceConfig) *Source { return &Source{cfg: cfg} }

// Name implements connect.SourceConnector.
func (s *Source) Name() string { return s.cfg.Name }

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
	probe, err := holocronnet.Dial(s.cfg.Addr, holocronnet.WithCredential(s.cfg.Credential))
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
	for i := 0; i < numTasks; i++ {
		owned := partitionsOwnedBy(int32(i), int32(numTasks), n)
		tasks[i] = &sourceTask{
			cfg:        s.cfg,
			partitions: owned,
		}
	}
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

	mu       sync.Mutex
	tr       *holocronnet.Transport
	consumer *sdk.Consumer
	closed   bool
}

func (t *sourceTask) Init(ctx context.Context, storedOffsets []map[string]any) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	tr, err := holocronnet.Dial(t.cfg.Addr, holocronnet.WithCredential(t.cfg.Credential))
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
