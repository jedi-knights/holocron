package holocron

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jedi-knights/holocron/connect"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// SinkConfig configures a mirror sink. The Connect worker consumes
// from the local topic SourceTopic (via the sink's group) and the
// sink task publishes each record to TargetTopic on the remote
// cluster at Addr.
//
// Directional note: SinkConfig is the "push to remote" side of the
// mirror. The pair with SourceConfig forms a bidirectional mirror
// topology: (Source on A ← Source on B, Sink on A → Sink on B)
// replicates in both directions.
type SinkConfig struct {
	// Name identifies the connector. Used as the consumer group
	// ID on the LOCAL broker so multiple SinkTasks share the
	// partition load.
	Name string
	// Addr is the REMOTE broker's network address — the one the
	// sink publishes to.
	Addr string
	// Credential authenticates against the remote broker.
	Credential sdk.Credential
	// TLSConfig configures TLS for the remote dial. Nil = plain TCP.
	TLSConfig *tls.Config
	// SourceTopic is the local topic the Connect worker reads
	// from and hands to this sink via Put.
	SourceTopic string
	// TargetTopic is the remote topic the sink publishes to.
	// Defaults to SourceTopic when empty.
	TargetTopic string
	// Linger controls how long the underlying sdk.Producer
	// accumulates records before flushing to the remote. Zero
	// means no linger (every Put publishes synchronously per
	// record), matching franz-go's "no linger" default. A small
	// linger (5 ms) typically trades <10 ms of worst-case extra
	// latency for 2–10× higher cross-cluster throughput.
	Linger time.Duration
	// MaxInFlight bounds how many Produce RPCs can be in flight
	// against the remote at once. Default 1 (strict in-order
	// publish per partition). Set > 1 to trade order for
	// throughput; see sdk.WithMaxInFlight's doc.
	MaxInFlight int
}

// Sink is a connect.SinkConnector that consumes records from a local
// Holocron topic (via the Connect worker's group) and publishes them
// to a remote cluster. Mirror streams in the "push" direction —
// counterpart to Source's "pull."
type Sink struct {
	cfg SinkConfig
}

// NewSink returns a mirror Sink with the supplied config.
func NewSink(cfg SinkConfig) *Sink { return &Sink{cfg: cfg} }

// Name implements connect.SinkConnector.
func (s *Sink) Name() string { return s.cfg.Name }

// Topics implements connect.SinkConnector. One local topic per sink;
// multi-topic mirroring is a composition of several Sinks sharing an
// ops config rather than a single multi-topic sink.
func (s *Sink) Topics() []string { return []string{s.cfg.SourceTopic} }

// Tasks implements connect.SinkConnector. Multiple tasks share one
// consumer group on the local broker, so the local broker's group
// coordinator spreads partitions across them. Each task owns its
// own sdk.Producer against the remote, so the remote sees
// independent publishers.
func (s *Sink) Tasks(maxTasks int) ([]connect.SinkTask, error) {
	if s.cfg.Name == "" {
		return nil, errors.New("holocron mirror sink: Name is required")
	}
	if s.cfg.Addr == "" {
		return nil, errors.New("holocron mirror sink: Addr is required")
	}
	if s.cfg.SourceTopic == "" {
		return nil, errors.New("holocron mirror sink: SourceTopic is required")
	}
	if maxTasks <= 0 {
		return nil, errors.New("holocron mirror sink: maxTasks must be > 0")
	}
	tasks := make([]connect.SinkTask, maxTasks)
	for i := range tasks {
		tasks[i] = &sinkTask{cfg: s.cfg}
	}
	return tasks, nil
}

// sinkTask owns one Producer against the remote cluster. Put queues
// records on that producer; Flush drains + checks AsyncErrors so
// the Connect worker only commits the local offset after remote
// durability is confirmed — that's the at-least-once mirror
// contract.
type sinkTask struct {
	cfg SinkConfig

	mu       sync.Mutex
	tr       *holocronnet.Transport
	producer *sdk.Producer
	closed   bool
}

func (t *sinkTask) Init(_ context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	opts := []holocronnet.Option{holocronnet.WithCredential(t.cfg.Credential)}
	if t.cfg.TLSConfig != nil {
		opts = append(opts, holocronnet.WithTLS(t.cfg.TLSConfig))
	}
	tr, err := holocronnet.Dial(t.cfg.Addr, opts...)
	if err != nil {
		return fmt.Errorf("holocron mirror sink: dial %s: %w", t.cfg.Addr, err)
	}
	prodOpts := []sdk.ProducerOption{}
	if t.cfg.Linger > 0 {
		prodOpts = append(prodOpts, sdk.WithLinger(t.cfg.Linger))
	}
	if t.cfg.MaxInFlight > 0 {
		prodOpts = append(prodOpts, sdk.WithMaxInFlight(t.cfg.MaxInFlight))
	}
	producer, err := sdk.NewProducer(tr, prodOpts...)
	if err != nil {
		_ = tr.Close()
		return fmt.Errorf("holocron mirror sink: NewProducer: %w", err)
	}
	t.tr = tr
	t.producer = producer
	return nil
}

// Put publishes each record to the remote via SendNoWait. Per-record
// errors go through the Producer's async-error counter; Flush
// surfaces that count so the Connect worker treats a failed batch
// as "don't commit the local offset" and the records get replayed.
func (t *sinkTask) Put(ctx context.Context, records []proto.Record) error {
	t.mu.Lock()
	p := t.producer
	t.mu.Unlock()
	if p == nil {
		return errors.New("holocron mirror sink: task not initialized")
	}
	target := t.cfg.TargetTopic
	if target == "" {
		target = t.cfg.SourceTopic
	}
	for _, r := range records {
		// Preserve key + value + headers; drop the local Offset /
		// Timestamp — the remote broker stamps those at append
		// time.
		if err := p.SendNoWait(ctx, target, proto.Record{
			Key:     r.Key,
			Value:   r.Value,
			Headers: r.Headers,
		}); err != nil {
			return fmt.Errorf("holocron mirror sink: SendNoWait: %w", err)
		}
	}
	return nil
}

// Flush drains the Producer's pending batches and returns an error
// if any async publish failed. Only a nil return from Flush
// instructs the Connect worker to commit the local consumer offset.
func (t *sinkTask) Flush(ctx context.Context) error {
	t.mu.Lock()
	p := t.producer
	t.mu.Unlock()
	if p == nil {
		return nil
	}
	if err := p.Flush(ctx); err != nil {
		return fmt.Errorf("holocron mirror sink: Flush: %w", err)
	}
	if n := p.AsyncErrors(); n > 0 {
		return fmt.Errorf("holocron mirror sink: %d async publish errors to remote", n)
	}
	return nil
}

func (t *sinkTask) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	t.closed = true
	var firstErr error
	if t.producer != nil {
		if err := t.producer.Close(); err != nil {
			firstErr = err
		}
		t.producer = nil
	}
	if t.tr != nil {
		if err := t.tr.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		t.tr = nil
	}
	return firstErr
}
