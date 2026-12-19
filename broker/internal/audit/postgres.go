// postgres.go is the production Sink. Writes each event to the
// shared `audit_events` table — same table identity-platform-go's
// eight services write to, same shape jk-metering polls. See
// go-platform/audit/durable/doc.go for the canonical table
// definition; this implementation is wire-shape-compatible.
package audit

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// DefaultTable is the shared table name jk-metering polls. Overridable
// per PostgresSink option, though no production deployment should
// change it — the metering shim hard-codes the same default.
const DefaultTable = "audit_events"

// DefaultWriteTimeout caps each INSERT. Healthy Postgres responds in
// a millisecond; the generous cap defends against a stalled
// connection stalling a request path's goroutine.
const DefaultWriteTimeout = 2 * time.Second

// Querier is the pgx surface the sink uses. A *pgxpool.Pool
// satisfies it; tests can stub it with a fake pgconn.CommandTag
// response.
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// PostgresSink inserts events into audit_events. The INSERT uses
// ON CONFLICT (event_id) DO NOTHING — a replay with the same ULID
// is a silent no-op, matching go-platform/audit/durable's contract
// so emitters can retry without duplicate rows.
type PostgresSink struct {
	db           Querier
	table        string
	writeTimeout time.Duration
}

// PostgresOption configures a PostgresSink at construction time.
type PostgresOption func(*PostgresSink)

// WithTable overrides DefaultTable. Composition-root escape hatch
// for staging environments running an alternate table name.
func WithTable(name string) PostgresOption {
	return func(s *PostgresSink) { s.table = name }
}

// WithWriteTimeout overrides DefaultWriteTimeout.
func WithWriteTimeout(d time.Duration) PostgresOption {
	return func(s *PostgresSink) { s.writeTimeout = d }
}

// NewPostgresSink constructs a sink bound to db. A nil db panics so
// a mis-composed startup fails loudly rather than at the first
// audited request.
func NewPostgresSink(db Querier, opts ...PostgresOption) *PostgresSink {
	if db == nil {
		panic("audit: NewPostgresSink called with nil Querier")
	}
	s := &PostgresSink{
		db:           db,
		table:        DefaultTable,
		writeTimeout: DefaultWriteTimeout,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Sink satisfies audit.Sink. Encodes the envelope as JSON and runs
// a single INSERT with ON CONFLICT DO NOTHING for idempotency.
func (s *PostgresSink) Sink(ctx context.Context, e Event) error {
	payload, err := e.JSON()
	if err != nil {
		return fmt.Errorf("audit: marshal event %s: %w", e.EventID, err)
	}
	if s.writeTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.writeTimeout)
		defer cancel()
	}
	query := fmt.Sprintf(`
		INSERT INTO %s (event_id, payload)
		VALUES ($1, $2)
		ON CONFLICT (event_id) DO NOTHING
	`, s.table)
	if _, err := s.db.Exec(ctx, query, e.EventID, payload); err != nil {
		return fmt.Errorf("audit: insert event %s: %w", e.EventID, err)
	}
	return nil
}
