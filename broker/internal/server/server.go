// Package server is the broker's transport layer: a TCP listener that
// translates wire frames into broker.Broker calls.
//
// Each connection is request-response synchronous: the client sends one
// frame, the server replies with one frame. Concurrent operations require
// multiple connections. Subscription is implemented as long-poll Fetch
// rather than server push, so the wire stays simple and consumers control
// their own backpressure.
package server

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/audit"
	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/broker/internal/broker"
	"github.com/jedi-knights/holocron/broker/internal/cluster"
	"github.com/jedi-knights/holocron/broker/internal/groups"
	"github.com/jedi-knights/holocron/broker/internal/log"
	"github.com/jedi-knights/holocron/broker/internal/metrics"
	brokerqueue "github.com/jedi-knights/holocron/broker/internal/queue"
	"github.com/jedi-knights/holocron/broker/internal/tenantstatus"
	"github.com/jedi-knights/holocron/broker/internal/topic"
	"github.com/jedi-knights/holocron/proto"
)

// serverMetrics is a small shim around *metrics.Registry so the hot
// path can increment gauges without repeating the nil check at every
// site. A zero-value serverMetrics is a no-op, so callers unaware of
// the metrics wiring still compile and run correctly.
type serverMetrics struct{ r *metrics.Registry }

func (m serverMetrics) openedConn() {
	if m.r != nil {
		m.r.IncOpenConnections()
	}
}

func (m serverMetrics) closedConn() {
	if m.r != nil {
		m.r.DecOpenConnections()
	}
}

func (m serverMetrics) dispatchStarted() {
	if m.r != nil {
		m.r.IncInFlightRequests()
	}
}

func (m serverMetrics) dispatchFinished() {
	if m.r != nil {
		m.r.DecInFlightRequests()
	}
}

// fetchCompressionThreshold is the minimum total payload size at which
// LZ4 actually beats the codec=None inline path. Below this, the
// per-response framing overhead and per-call CPU cost outweigh the
// bandwidth savings.
const fetchCompressionThreshold = 256

// fetchCompressionWorthIt reports whether the total record-value size
// across records crosses the threshold for LZ4 to pay off.
func fetchCompressionWorthIt(records []proto.Record) bool {
	var total int
	for _, r := range records {
		total += len(r.Value)
		if total >= fetchCompressionThreshold {
			return true
		}
	}
	return false
}

// Server accepts TCP connections and dispatches wire requests to a Broker.
type Server struct {
	core *broker.Broker

	// ctx is cancelled by Close so long-poll handlers (e.g. the
	// HeartbeatWait long-poll path) unblock immediately during
	// shutdown rather than waiting out their own deadlines.
	ctx       context.Context
	cancelCtx context.CancelFunc

	mu                   sync.Mutex
	listener             net.Listener
	conns                map[net.Conn]*connState
	closing              bool
	wg                   sync.WaitGroup
	verifier             auth.TokenVerifier       // produces a Principal at handshake; defaults to AnonymousVerifier
	authorizer           auth.Authorizer          // gates per-op actions; defaults to AllowAllAuthorizer
	produceQuotas        map[string]*tokenBucket  // per-Principal-Subject produce limiter
	fetchQuotas          map[string]*tokenBucket  // per-Principal-Subject fetch limiter
	accountProduceQuotas map[string]*tokenBucket  // per-Principal-Account produce limiter
	accountFetchQuotas   map[string]*tokenBucket  // per-Principal-Account fetch limiter
	accountLimits        map[string]AccountLimits // per-Principal-Account CreateTopic caps

	// queues is the optional queue-model manager. Nil when the
	// broker was constructed without queue support; when set, the
	// server routes OpQueueCreate/Consume/Ack/Nack to it. Set once
	// at startup via SetQueueManager — never reassigned under
	// concurrent dispatch.
	queues *brokerqueue.Manager

	// pubsub is the optional ephemeral pub/sub tier state (M2
	// slice 4+). Nil when the broker was constructed without the
	// pub/sub router; the four pub/sub opcodes surface
	// StatusInvalidRequest in that case.
	pubsub *pubsubState

	// nextConnID allocates a monotonic identifier per accepted
	// connection so pub/sub subscribers can be keyed by (conn,
	// SubscriptionID) without relying on net.Conn pointer
	// identity.
	nextConnID atomic.Uint64

	// auditEmitter emits ADR-0018-shaped broker.topic.* events
	// directly (CreateTopic / DeleteTopic). Nil = audit disabled;
	// NopEmitter from the audit package is the operator-neutral
	// default.
	//
	// auditAggregator folds the hot broker.message.{published,
	// consumed} path into per-window events (ADR-0006 §3). Nil =
	// audit disabled on the hot path; Record is a no-op in that case.
	//
	// Both wire via SetAudit at composition time from the broker's
	// Fly-side HOLOCRON_AUDIT_DSN envelope.
	auditEmitter    audit.Emitter
	auditAggregator *audit.Aggregator

	// tenantStatus enforces the subscription-state side of
	// connection authz (ADR-0006 §6). Nil disables the check — the
	// operator path (empty account claim) and pre-portal deploys
	// keep working. Wired via SetTenantStatusChecker at composition
	// time from the HOLOCRON_PROVISIONING_LISTEN / audit pool
	// envelope.
	tenantStatus tenantstatus.Checker
}

// SetQueueManager wires the queue overlay into this server. Call
// once at startup before Listen. A nil manager (or a server
// constructed without this call) causes queue opcodes to surface
// StatusInvalidRequest so v12 clients get a clear "not configured"
// signal rather than a hang.
func (s *Server) SetQueueManager(m *brokerqueue.Manager) {
	s.queues = m
}

// SetAudit wires ADR-0018 audit emission into the four broker
// wire-path sites (topic.created / topic.deleted / message.published
// aggregated / message.consumed aggregated). Call once at startup
// before Listen. Either argument may be nil — a nil emitter
// resolves to audit.NopEmitter (topic events discarded); a nil
// aggregator makes the hot-path recordPublish / recordConsume
// helpers no-ops. Passing both as nil preserves pre-ADR-0006
// behavior for operator-mode deployments (empty account string).
func (s *Server) SetAudit(emitter audit.Emitter, aggregator *audit.Aggregator) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.auditEmitter = emitter
	s.auditAggregator = aggregator
}

// SetTenantStatusChecker wires the ADR-0006 §6 grace/cancel gate
// into the handshake path. Call once at startup before Listen.
// A nil checker preserves pre-portal behavior — the gate is
// skipped and the server admits every authenticated handshake as
// before. Operator-mode connections (empty Principal.Account) also
// bypass regardless; the gate only fires for non-empty tenants.
func (s *Server) SetTenantStatusChecker(c tenantstatus.Checker) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tenantStatus = c
}

// CloseAudit drains any in-flight aggregator windows. Called from
// the composition root's SIGTERM handler before the Postgres pool
// closes so no billable window is lost on graceful shutdown.
// Returns the first emitter error encountered; subsequent windows
// still flush so one transient failure cannot leak the rest.
func (s *Server) CloseAudit(ctx context.Context) error {
	s.mu.Lock()
	agg := s.auditAggregator
	s.mu.Unlock()
	if agg == nil {
		return nil
	}
	return agg.Close(ctx)
}

// recordTopicEvent emits a topic.created / topic.deleted event via
// the direct emitter (not the aggregator — topic lifecycle is low-
// volume and benefits from per-call precision). A nil emitter is a
// no-op. Errors are logged via metrics, never bubbled: a Postgres
// hiccup on audit is not grounds for refusing a legitimate client
// CreateTopic call.
func (s *Server) recordTopicEvent(ctx context.Context, p auth.Principal, eventType, action, topicName string, attrs map[string]any) {
	s.mu.Lock()
	emitter := s.auditEmitter
	s.mu.Unlock()
	if emitter == nil || p.Account == "" {
		// Operator path (empty account) is not billed; ADR-0006 §1.
		return
	}
	_ = emitter.Emit(ctx, audit.Event{
		EventType:      eventType,
		Service:        audit.Service,
		ActorType:      audit.ActorTypeService,
		ActorID:        p.Subject,
		SubjectID:      p.Account,
		ClientID:       p.Subject,
		Resource:       "broker:topic:" + topicName,
		ResourceKind:   audit.ResourceKindBrokerTopic,
		ResourceID:     topicName,
		ResourceParent: p.Account,
		ResourcePath:   p.Account + "/" + topicName,
		Action:         action,
		Decision:       audit.DecisionAllow,
		Attrs:          attrs,
	})
}

// recordMessageSample folds one publish or consume into the per-
// window aggregator. A nil aggregator makes this a no-op so the
// hot path has one branch and no Postgres contact under operator
// mode.
func (s *Server) recordMessageSample(ctx context.Context, sample audit.Sample) {
	s.mu.Lock()
	agg := s.auditAggregator
	s.mu.Unlock()
	if agg == nil {
		return
	}
	_ = agg.Record(ctx, sample)
}

// AccountLimits caps the resources a single tenant account can own.
// Enforcement fires at CreateTopic — before the registry commits,
// the server counts the caller account's existing topics and sums
// their partitions, and rejects when the proposed create would push
// either count past its cap. A zero field means unlimited on that
// axis. Apply via SetAccountLimits (or embed.WithAccountLimits at
// the Listen layer).
type AccountLimits struct {
	// MaxTopics caps the number of topics an account may own. Zero
	// disables the topic-count limit.
	MaxTopics int
	// MaxPartitions caps the sum of PartitionCount across every topic
	// an account owns. Zero disables the partition-sum limit.
	MaxPartitions int
}

// Quota configures a per-API-key bandwidth limit. Produce quotas count
// outgoing record-value bytes; fetch quotas count returned bytes. Apply
// via SetQuotas (or embed.WithQuotas at the Listen layer).
type Quota struct {
	// ProduceBytesPerSec is the steady-state produce throughput
	// allowed for the API key. Zero disables produce limiting.
	ProduceBytesPerSec int64
	// ProduceBurstBytes is the produce bucket size. Zero defaults to
	// one second's worth (ProduceBytesPerSec).
	ProduceBurstBytes int64
	// FetchBytesPerSec is the steady-state fetch throughput allowed
	// for the API key. Zero disables fetch limiting.
	FetchBytesPerSec int64
	// FetchBurstBytes is the fetch bucket size. Zero defaults to one
	// second's worth (FetchBytesPerSec).
	FetchBurstBytes int64
}

// SetQuotas installs per-API-key produce + fetch quotas. Existing
// connections pick up the new limits on their next request. An empty
// map clears every limit (the default).
func (s *Server) SetQuotas(quotas map[string]Quota) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(quotas) == 0 {
		s.produceQuotas = nil
		s.fetchQuotas = nil
		return
	}
	s.produceQuotas = make(map[string]*tokenBucket, len(quotas))
	s.fetchQuotas = make(map[string]*tokenBucket, len(quotas))
	for key, q := range quotas {
		if q.ProduceBytesPerSec > 0 {
			burst := q.ProduceBurstBytes
			if burst <= 0 {
				burst = q.ProduceBytesPerSec
			}
			s.produceQuotas[key] = newTokenBucket(q.ProduceBytesPerSec, burst)
		}
		if q.FetchBytesPerSec > 0 {
			burst := q.FetchBurstBytes
			if burst <= 0 {
				burst = q.FetchBytesPerSec
			}
			s.fetchQuotas[key] = newTokenBucket(q.FetchBytesPerSec, burst)
		}
	}
}

// limiterFor returns the produce token bucket for apiKey, or nil when
// no produce quota applies. Safe for concurrent use.
func (s *Server) limiterFor(apiKey string) *tokenBucket {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.produceQuotas == nil {
		return nil
	}
	return s.produceQuotas[apiKey]
}

// fetchLimiterFor returns the fetch token bucket for apiKey, or nil
// when no fetch quota applies.
func (s *Server) fetchLimiterFor(apiKey string) *tokenBucket {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fetchQuotas == nil {
		return nil
	}
	return s.fetchQuotas[apiKey]
}

// SetAccountQuotas installs per-account produce + fetch quotas. These
// run in addition to the per-subject quotas installed by SetQuotas:
// a request must pass both limiters to proceed. An empty account
// (operator / no-auth) matches no entry and is not rate-limited by
// this axis.
func (s *Server) SetAccountQuotas(quotas map[string]Quota) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(quotas) == 0 {
		s.accountProduceQuotas = nil
		s.accountFetchQuotas = nil
		return
	}
	s.accountProduceQuotas = make(map[string]*tokenBucket, len(quotas))
	s.accountFetchQuotas = make(map[string]*tokenBucket, len(quotas))
	for key, q := range quotas {
		if q.ProduceBytesPerSec > 0 {
			burst := q.ProduceBurstBytes
			if burst <= 0 {
				burst = q.ProduceBytesPerSec
			}
			s.accountProduceQuotas[key] = newTokenBucket(q.ProduceBytesPerSec, burst)
		}
		if q.FetchBytesPerSec > 0 {
			burst := q.FetchBurstBytes
			if burst <= 0 {
				burst = q.FetchBytesPerSec
			}
			s.accountFetchQuotas[key] = newTokenBucket(q.FetchBytesPerSec, burst)
		}
	}
}

// accountLimiterFor returns the produce token bucket for the given
// account, or nil when no per-account produce quota applies.
func (s *Server) accountLimiterFor(account string) *tokenBucket {
	if account == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.accountProduceQuotas == nil {
		return nil
	}
	return s.accountProduceQuotas[account]
}

// SetAccountLimits installs per-account resource caps enforced at
// CreateTopic. An empty map clears every limit. Existing topics are
// not retro-pruned — limits only gate new creates.
func (s *Server) SetAccountLimits(limits map[string]AccountLimits) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(limits) == 0 {
		s.accountLimits = nil
		return
	}
	s.accountLimits = make(map[string]AccountLimits, len(limits))
	for k, v := range limits {
		s.accountLimits[k] = v
	}
}

// accountLimitFor returns the cap for the given account and whether
// one applies. An empty account (operator / no-auth) is always
// unlimited on this axis regardless of configuration.
func (s *Server) accountLimitFor(account string) (AccountLimits, bool) {
	if account == "" {
		return AccountLimits{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.accountLimits == nil {
		return AccountLimits{}, false
	}
	lim, ok := s.accountLimits[account]
	return lim, ok
}

// enforceAccountLimits rejects a CreateTopic when the proposed create
// would push the account past its configured topic-count or
// partition-sum cap. O(N) in total topic count — acceptable at
// Wave-1 scale; if it bites, the registry can grow a per-account
// counter and the walk goes away. Races between two concurrent
// creates by the same account can both observe count=N-1 and both
// proceed; registry-side duplicate-name detection catches the
// collision, and a tenant racing their own quota is non-pathological.
func (s *Server) enforceAccountLimits(account string, proposed int32) error {
	lim, ok := s.accountLimitFor(account)
	if !ok {
		return nil
	}
	var count int
	var partitionSum int32
	for _, cfg := range s.core.Registry().List() {
		if cfg.Account != account {
			continue
		}
		count++
		partitionSum += cfg.PartitionCount
	}
	if lim.MaxTopics > 0 && count+1 > lim.MaxTopics {
		return fmt.Errorf("account topic limit exceeded: %d > %d", count+1, lim.MaxTopics)
	}
	if lim.MaxPartitions > 0 && int(partitionSum+proposed) > lim.MaxPartitions {
		return fmt.Errorf("account partition limit exceeded: %d > %d", partitionSum+proposed, lim.MaxPartitions)
	}
	return nil
}

// accountFetchLimiterFor returns the fetch token bucket for the given
// account, or nil when no per-account fetch quota applies.
func (s *Server) accountFetchLimiterFor(account string) *tokenBucket {
	if account == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.accountFetchQuotas == nil {
		return nil
	}
	return s.accountFetchQuotas[account]
}

// SetAPIKeys configures the set of API keys this Server accepts. An
// empty set disables authentication (any handshake is admitted).
//
// Internally constructs an auth.APIKeyVerifier and routes through
// SetVerifier — preserved for embed.WithAPIKeys callers; new code
// should use SetVerifier directly.
func (s *Server) SetAPIKeys(keys []string) {
	if len(keys) == 0 {
		s.SetVerifier(auth.AnonymousVerifier{})
		return
	}
	s.SetVerifier(auth.NewAPIKeyVerifier(keys...))
}

// SetVerifier installs an auth.TokenVerifier. The verifier is called
// once per connection at handshake; the resulting Principal flows
// through dispatch into per-op handlers, which consult the configured
// Authorizer for produce / consume / admin enforcement.
func (s *Server) SetVerifier(v auth.TokenVerifier) {
	if v == nil {
		v = auth.AnonymousVerifier{}
	}
	s.mu.Lock()
	s.verifier = v
	s.mu.Unlock()
}

// SetAuthorizer installs an auth.Authorizer. The authorizer is called
// at every per-op boundary that gates produce / consume / admin (PR 2
// covers produce + consume; PR 3 adds admin). Defaults to
// AllowAllAuthorizer — every action admitted regardless of scopes —
// which is the right shape when no verifier is configured. When
// callers install a real verifier, they should also install
// ScopeAuthorizer (or another deny-by-default authorizer); the
// embed.WithAuthVerifier option does this automatically.
func (s *Server) SetAuthorizer(a auth.Authorizer) {
	if a == nil {
		a = auth.AllowAllAuthorizer{}
	}
	s.mu.Lock()
	s.authorizer = a
	s.mu.Unlock()
}

// authorize is the per-handler boundary that consults the configured
// Authorizer. Returns nil when the action is permitted; returns an
// auth.ErrUnauthorized-wrapped error otherwise. Handlers translate
// that error into proto.StatusForbidden on the wire.
func (s *Server) authorize(p auth.Principal, action auth.Action, resource string) error {
	s.mu.Lock()
	az := s.authorizer
	s.mu.Unlock()
	return az.Authorize(p, action, resource)
}

// New returns a Server bound to the given Broker. The default
// verifier is AnonymousVerifier and the default authorizer is
// AllowAllAuthorizer — every handshake admits, every action passes,
// and the broker behaves as if no auth were configured. Callers wire
// a real verifier via SetVerifier (or SetAPIKeys for the legacy
// bearer flow); SetAuthorizer (typically auto-installed by
// embed.WithAuthVerifier) flips into deny-by-default mode.
func New(b *broker.Broker) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		core:       b,
		ctx:        ctx,
		cancelCtx:  cancel,
		conns:      make(map[net.Conn]*connState),
		verifier:   auth.AnonymousVerifier{},
		authorizer: auth.AllowAllAuthorizer{},
	}
}

// ListenOption configures a Listen call.
type ListenOption func(*listenOpts)

type listenOpts struct {
	tlsConfig *tls.Config
}

// WithTLS wraps the listener in TLS using the supplied config. Both
// server certs and (optionally) client-cert verification flow through
// the standard tls.Config.
func WithTLS(cfg *tls.Config) ListenOption {
	return func(o *listenOpts) { o.tlsConfig = cfg }
}

// Listen starts accepting connections on addr. The listener runs until
// Close is called. Returns the listener address (useful when addr was ":0"
// for tests).
func (s *Server) Listen(addr string, opts ...ListenOption) (net.Addr, error) {
	cfg := listenOpts{}
	for _, o := range opts {
		o(&cfg)
	}
	var (
		ln  net.Listener
		err error
	)
	if cfg.tlsConfig != nil {
		ln, err = tls.Listen("tcp", addr, cfg.tlsConfig)
	} else {
		ln, err = net.Listen("tcp", addr)
	}
	if err != nil {
		return nil, fmt.Errorf("server: listen %s: %w", addr, err)
	}
	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()
	s.wg.Add(1)
	go s.acceptLoop(ln)
	return ln.Addr(), nil
}

func (s *Server) acceptLoop(ln net.Listener) {
	defer s.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closing := s.closing
			s.mu.Unlock()
			if closing {
				return
			}
			if errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		s.mu.Lock()
		if s.closing {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		cs := newConnState(s.nextConnID.Add(1), conn)
		s.conns[conn] = cs
		s.mu.Unlock()
		s.wg.Add(1)
		go s.serveConn(conn, cs)
	}
}

// Close stops accepting new connections, closes existing ones, and waits
// for all in-flight handlers to return. Any long-poll handlers (e.g.
// the long-poll heartbeat path) unblock immediately because s.ctx is
// cancelled before the conns are closed.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return nil
	}
	s.closing = true
	ln := s.listener
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	s.cancelCtx()
	if ln != nil {
		_ = ln.Close()
	}
	for _, c := range conns {
		_ = c.Close()
	}
	s.wg.Wait()
	return nil
}

// isLongPollOp reports whether op may block the handler for an
// extended period waiting on broker-side state (new records, rebalance
// signal). These ops must dispatch off the connection's reader
// goroutine so faster requests pipelined behind them are not stalled.
// Everything else returns promptly and dispatches inline.
func isLongPollOp(op proto.OpCode) bool {
	switch op {
	case proto.OpFetch, proto.OpHeartbeat, proto.OpPubSubSubscribe:
		return true
	default:
		return false
	}
}

// serveConn handles one TCP connection. After a synchronous handshake,
// the connection enters pipelined mode: a reader loop dispatches each
// request inline unless it is a long-poll op (Fetch, Heartbeat), in
// which case it spawns a handler goroutine so slow handlers don't
// block faster ones on the same connection. A writer goroutine
// serializes response frames to the real conn — wire v11's per-frame
// reqID lets the client correlate interleaved responses back to
// requests.
func (s *Server) serveConn(conn net.Conn, cs *connState) {
	defer s.wg.Done()
	connID := cs.id
	defer s.releaseConnPubSub(connID)
	m := serverMetrics{r: s.core.Metrics()}
	m.openedConn()
	defer m.closedConn()
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		_ = conn.Close()
	}()

	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)

	principal, hs, err := s.handshake(r, w)
	if err != nil {
		return
	}
	cs.identify(principal, hs.ClientID)
	if err := w.Flush(); err != nil {
		return
	}

	// responses is the writer-serialization point. Each handler
	// builds its response frame in a bytes.Buffer and sends the
	// finished bytes through here; the writer goroutine drains and
	// Flushes to the real conn. A failed write closes the conn,
	// which unblocks the reader loop.
	responses := make(chan []byte, 64)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for frame := range responses {
			if _, err := w.Write(frame); err != nil {
				_ = conn.Close()
				for range responses { //nolint:revive — drain so senders don't deadlock on close
				}
				return
			}
			if err := w.Flush(); err != nil {
				_ = conn.Close()
				for range responses { //nolint:revive — drain so senders don't deadlock on close
				}
				return
			}
		}
	}()

	var handlersWG sync.WaitGroup
readLoop:
	for {
		op, reqID, body, err := proto.ReadFrame(r)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				// Internal error for an unparsable frame — inline
				// (no goroutine) so a corrupted connection fails
				// fast rather than spawning yet another handler.
				var buf bytes.Buffer
				_ = proto.WriteErrorResponse(&buf, op, reqID, proto.StatusInternal, err.Error())
				select {
				case responses <- buf.Bytes():
				default:
				}
			}
			break
		}
		cs.touch(op)
		if isLongPollOp(op) {
			// Long-poll ops (Fetch, Heartbeat) must run off the
			// reader goroutine so one blocked handler doesn't stall
			// faster calls pipelined behind it on the same conn.
			handlersWG.Add(1)
			m.dispatchStarted()
			go func(op proto.OpCode, reqID uint32, body []byte) {
				defer handlersWG.Done()
				defer m.dispatchFinished()
				var buf bytes.Buffer
				_ = s.dispatch(op, reqID, principal, body, &buf, connID)
				if buf.Len() == 0 {
					return
				}
				select {
				case responses <- buf.Bytes():
				case <-s.ctx.Done():
				}
			}(op, reqID, body)
			continue
		}
		// Non-long-poll ops complete quickly — dispatch inline to
		// skip the per-request goroutine spawn and its attendant
		// scheduler + stack allocation. The writer goroutine owns
		// the socket, so the reader blocking briefly on `responses`
		// is fine; one connection's requests are naturally ordered
		// anyway.
		m.dispatchStarted()
		var buf bytes.Buffer
		_ = s.dispatch(op, reqID, principal, body, &buf, connID)
		m.dispatchFinished()
		if buf.Len() == 0 {
			continue
		}
		select {
		case responses <- buf.Bytes():
		case <-s.ctx.Done():
			break readLoop
		}
	}
	// Drain outstanding handlers before closing the response channel
	// so their responses land on the wire where possible.
	handlersWG.Wait()
	close(responses)
	<-writerDone
}

// handshake validates the wire version and runs the configured
// verifier against the credential the client presented. Returns the
// resulting auth.Principal, which flows through dispatch into every
// per-op handler so the authorizer can gate by Subject, Account, and
// Scopes. Anonymous deployments (default AnonymousVerifier) yield the
// Anonymous principal; the AllowAllAuthorizer admits it everywhere.
func (s *Server) handshake(r io.Reader, w io.Writer) (auth.Principal, proto.HandshakeRequest, error) {
	op, reqID, body, err := proto.ReadFrame(r)
	if err != nil {
		return auth.Principal{}, proto.HandshakeRequest{}, err
	}
	if op != proto.OpHandshake {
		_ = proto.WriteErrorResponse(w, op, reqID, proto.StatusInvalidRequest, "expected handshake")
		return auth.Principal{}, proto.HandshakeRequest{}, errors.New("handshake: wrong opcode")
	}
	hs, err := proto.DecodeHandshakeRequest(body)
	if err != nil {
		_ = proto.WriteErrorResponse(w, op, reqID, proto.StatusInvalidRequest, err.Error())
		return auth.Principal{}, proto.HandshakeRequest{}, err
	}
	// Accept any version in the range [MinSupportedWireVersion,
	// WireVersion] inclusive. An older-version handshake proceeds,
	// but the response byte carries the client's version — not the
	// server's — so the client knows which opcode subset it may
	// invoke. Queue opcodes (v12+) sent by a v11 client will be
	// rejected downstream with StatusInvalidRequest. See
	// docs/multimodel/questions-answered.md Q6.
	if hs.Version < proto.MinSupportedWireVersion || hs.Version > proto.WireVersion {
		_ = proto.WriteErrorResponse(w, op, reqID, proto.StatusVersionMismatch,
			fmt.Sprintf("server speaks v%d..v%d, client v%d", proto.MinSupportedWireVersion, proto.WireVersion, hs.Version))
		return auth.Principal{}, proto.HandshakeRequest{}, errors.New("handshake: version mismatch")
	}
	s.mu.Lock()
	verifier := s.verifier
	s.mu.Unlock()
	cred := auth.Credential{
		Kind:  auth.CredentialKind(hs.CredentialKind),
		Bytes: hs.Credential,
	}
	principal, err := verifier.Verify(cred)
	if err != nil {
		_ = proto.WriteErrorResponse(w, op, reqID, proto.StatusUnauthorized, err.Error())
		return auth.Principal{}, proto.HandshakeRequest{}, fmt.Errorf("handshake: %w", err)
	}
	if err := s.gateTenantStatus(principal); err != nil {
		_ = proto.WriteErrorResponse(w, op, reqID, proto.StatusPaymentRequired, err.Error())
		return auth.Principal{}, proto.HandshakeRequest{}, fmt.Errorf("handshake: %w", err)
	}
	return principal, hs, proto.WriteResponse(w, op, reqID, proto.StatusOK, []byte{hs.Version})
}

// gateTenantStatus runs the ADR-0006 §6 subscription-state check.
// Returns nil (admit) when:
//   - no Checker is wired (pre-portal / operator deploys)
//   - Principal.Account is empty (operator path, ADR-0006 §1)
//   - the Checker returns nil
//
// Otherwise returns the Checker's error unchanged so the caller can
// errors.Is against ErrCanceled / ErrPastGrace / ErrUnknownTenant
// in tests. Split from handshake so the gocyclo budget stays flat.
func (s *Server) gateTenantStatus(p auth.Principal) error {
	s.mu.Lock()
	checker := s.tenantStatus
	s.mu.Unlock()
	if checker == nil || p.Account == "" {
		return nil
	}
	tenantID, err := tenantstatus.ParseTenantID(p.Account)
	if err != nil {
		return err
	}
	// A 2s budget caps the handshake-blocking lookup — on a slow
	// Postgres the client sees a prompt StatusPaymentRequired with
	// an operator-actionable error rather than a connection hang.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return checker.CheckAllowed(ctx, tenantID, time.Now().UTC())
}

func (s *Server) dispatch(op proto.OpCode, reqID uint32, p auth.Principal, body []byte, w io.Writer, connID uint64) error {
	switch op {
	case proto.OpProduce:
		return s.handleProduce(p, reqID, body, w)
	case proto.OpFetch:
		return s.handleFetch(p, reqID, body, w)
	case proto.OpMetadata:
		return s.handleMetadata(p, reqID, body, w)
	case proto.OpCreateTopic:
		return s.handleCreateTopic(p, reqID, body, w)
	case proto.OpHighWater:
		return s.handleHighWater(reqID, body, w)
	case proto.OpClusterMembers:
		return s.handleClusterMembers(reqID, body, w)
	case proto.OpAddVoter:
		return s.handleAddVoter(p, reqID, body, w)
	case proto.OpRemoveVoter:
		return s.handleRemoveVoter(p, reqID, body, w)
	case proto.OpListSegments:
		return s.handleListSegments(reqID, body, w)
	case proto.OpFetchSegmentChunk:
		return s.handleFetchSegmentChunk(reqID, body, w)
	case proto.OpDeleteTopic:
		return s.handleDeleteTopic(p, reqID, body, w)
	case proto.OpListTopics:
		return s.handleListTopics(p, reqID, w)
	case proto.OpListGroups:
		return s.handleListGroups(reqID, body, w)
	case proto.OpDescribeGroup:
		return s.handleDescribeGroup(reqID, body, w)
	case proto.OpListGroupOffsets:
		return s.handleListGroupOffsets(reqID, body, w)
	case proto.OpDeleteGroup:
		return s.handleDeleteGroup(reqID, body, w)
	case proto.OpClusterStatus:
		return s.handleClusterStatus(reqID, body, w)
	case proto.OpUpdateTopicConfig:
		return s.handleUpdateTopicConfig(p, reqID, body, w)
	case proto.OpCommit:
		return s.handleCommit(reqID, body, w)
	case proto.OpJoinGroup:
		return s.handleJoinGroup(reqID, body, w)
	case proto.OpHeartbeat:
		return s.handleHeartbeat(reqID, body, w)
	case proto.OpLeaveGroup:
		return s.handleLeaveGroup(reqID, body, w)
	case proto.OpSync:
		return s.handleSync(reqID, body, w)
	case proto.OpProduceBatch:
		return s.handleProduceBatch(p, reqID, body, w)
	case proto.OpQueueCreate:
		return s.handleQueueCreate(reqID, body, w)
	case proto.OpQueueConsume:
		return s.handleQueueConsume(reqID, body, w)
	case proto.OpQueueAck:
		return s.handleQueueAck(reqID, body, w)
	case proto.OpQueueNack:
		return s.handleQueueNack(reqID, body, w)
	case proto.OpQueuePublish:
		return s.handleQueuePublish(reqID, body, w)
	case proto.OpQueueFlow:
		return s.handleQueueFlow(reqID, body, w)
	case proto.OpPubSubPublish:
		return s.handlePubSubPublish(reqID, body, w)
	case proto.OpPubSubSubscribe:
		return s.handlePubSubSubscribe(reqID, body, w, connID)
	case proto.OpPubSubUnsubscribe:
		return s.handlePubSubUnsubscribe(reqID, body, w, connID)
	case proto.OpPubSubTree:
		return s.handlePubSubTree(reqID, w)
	default:
		return proto.WriteErrorResponse(w, op, reqID, proto.StatusInvalidRequest,
			fmt.Sprintf("unknown opcode 0x%02x", byte(op)))
	}
}

func (s *Server) handleProduce(p auth.Principal, reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeProduceRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpProduce, reqID, proto.StatusInvalidRequest, err.Error())
	}
	if err := s.authorize(p, auth.ActionProduce, req.Topic); err != nil {
		return proto.WriteErrorResponse(w, proto.OpProduce, reqID, proto.StatusForbidden, err.Error())
	}
	if limiter := s.limiterFor(p.Subject); limiter != nil {
		if !limiter.take(int64(len(req.Record.Value))) {
			return proto.WriteErrorResponse(w, proto.OpProduce, reqID, proto.StatusRateLimited,
				"produce quota exceeded")
		}
	}
	if limiter := s.accountLimiterFor(p.Account); limiter != nil {
		if !limiter.take(int64(len(req.Record.Value))) {
			return proto.WriteErrorResponse(w, proto.OpProduce, reqID, proto.StatusRateLimited,
				"account produce quota exceeded")
		}
	}
	pref := proto.PartitionRef{Topic: req.Topic, Index: req.Partition}
	ctx := auth.WithPrincipal(context.Background(), p)
	offset, err := s.core.Publish(ctx, pref, req.Record)
	if err != nil {
		return s.respondError(w, proto.OpProduce, reqID, err)
	}
	s.recordMessageSample(ctx, audit.Sample{
		Tenant:    p.Account,
		Topic:     req.Topic,
		Bytes:     int64(len(req.Record.Value)),
		Direction: audit.DirectionPublish,
		ActorID:   p.Subject,
		ClientID:  p.Subject,
	})
	return proto.WriteResponse(w, proto.OpProduce, reqID, proto.StatusOK,
		proto.ProduceResponse{Offset: offset}.Encode())
}

// respondError writes the appropriate wire response for a broker error,
// translating cluster-mode "not leader" into StatusNotLeader with the
// leader's network address as the message body so the SDK can redirect.
func (s *Server) respondError(w io.Writer, op proto.OpCode, reqID uint32, err error) error {
	var notLeader *broker.ErrNotLeader
	if errors.As(err, &notLeader) {
		return proto.WriteErrorResponse(w, op, reqID, proto.StatusNotLeader, notLeader.LeaderAddr)
	}
	return proto.WriteErrorResponse(w, op, reqID, classifyBrokerError(err), err.Error())
}

func (s *Server) handleFetch(p auth.Principal, reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeFetchRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpFetch, reqID, proto.StatusInvalidRequest, err.Error())
	}
	if err := s.authorize(p, auth.ActionConsume, req.Topic); err != nil {
		return proto.WriteErrorResponse(w, proto.OpFetch, reqID, proto.StatusForbidden, err.Error())
	}
	pref := proto.PartitionRef{Topic: req.Topic, Index: req.Partition}
	deadline := time.Now().Add(time.Duration(req.MaxWaitMs) * time.Millisecond)
	maxRecs := int(req.MaxRecords)
	if maxRecs <= 0 {
		maxRecs = 1
	}

	for {
		// Capture the notify channel BEFORE Read so a Publish that
		// lands between Read and the select arm is still observed:
		// the channel closes synchronously inside Publish, so even
		// if the close happens before we park on the select the
		// receive returns immediately.
		notify := s.core.AppendNotify(pref)
		records, err := s.core.Read(context.Background(), pref, req.FromOffset, maxRecs)
		if err != nil {
			return proto.WriteErrorResponse(w, proto.OpFetch, reqID, classifyBrokerError(err), err.Error())
		}
		if len(records) > 0 || !time.Now().Before(deadline) {
			if len(records) > 0 {
				var bytes int64
				for _, r := range records {
					bytes += int64(len(r.Value))
				}
				if limiter := s.fetchLimiterFor(p.Subject); limiter != nil {
					if !limiter.take(bytes) {
						return proto.WriteErrorResponse(w, proto.OpFetch, reqID, proto.StatusRateLimited,
							"fetch quota exceeded")
					}
				}
				if limiter := s.accountFetchLimiterFor(p.Account); limiter != nil {
					if !limiter.take(bytes) {
						return proto.WriteErrorResponse(w, proto.OpFetch, reqID, proto.StatusRateLimited,
							"account fetch quota exceeded")
					}
				}
				// Billable sample lands here (after limiters, before
				// response write). FetchRequest is group-agnostic on the
				// wire; ConsumerGroup stays empty — operators that want
				// per-group billing can join via OpCommit / group
				// offsets tables.
				s.recordMessageSample(context.Background(), audit.Sample{
					Tenant:    p.Account,
					Topic:     req.Topic,
					Bytes:     bytes,
					Direction: audit.DirectionConsume,
					ActorID:   p.Subject,
					ClientID:  p.Subject,
				})
			}
			// Pick a response codec the client accepts. LZ4 only pays
			// for itself once the payload exceeds the per-response
			// frame overhead; below that, the codec=None inline path
			// is cheaper.
			codec := proto.CodecNone
			if req.AcceptCodec == proto.CodecLZ4 && fetchCompressionWorthIt(records) {
				codec = proto.CodecLZ4
			}
			return proto.WriteResponse(w, proto.OpFetch, reqID, proto.StatusOK,
				proto.FetchResponse{Records: records, Codec: codec}.Encode())
		}
		// Wait for the next Publish to this partition or the
		// deadline, whichever comes first. One wake per iteration;
		// the next loop pass re-reads and either returns records or
		// hits the deadline branch above.
		select {
		case <-notify:
		case <-time.After(time.Until(deadline)):
		}
	}
}

func (s *Server) handleMetadata(p auth.Principal, reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeMetadataRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpMetadata, reqID, proto.StatusInvalidRequest, err.Error())
	}
	cfg, err := s.core.Registry().Get(req.Topic)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpMetadata, reqID, proto.StatusUnknownTopic, err.Error())
	}
	// Fail-closed: a cross-tenant request replies as if the topic
	// does not exist. Any other status (Forbidden, Unauthorized) would
	// leak the topic's existence to the wrong tenant.
	if !accountVisibleTo(p.Account, cfg.Account) {
		return proto.WriteErrorResponse(w, proto.OpMetadata, reqID, proto.StatusUnknownTopic,
			fmt.Sprintf("unknown topic: %q", req.Topic))
	}
	return proto.WriteResponse(w, proto.OpMetadata, reqID, proto.StatusOK,
		proto.MetadataResponse{PartitionCount: cfg.PartitionCount}.Encode())
}

// accountVisibleTo returns true when a Principal in account 'viewer'
// may see a topic owned by account 'owner'. The operator (viewer == "")
// sees every topic; a tenant sees only their own. An unowned topic
// (owner == "") is visible only to the operator.
func accountVisibleTo(viewer, owner string) bool {
	return auth.AccountVisible(viewer, owner)
}

// enforceAccountNamespace returns an error if a tenant Principal tries
// to create a topic outside its own namespace. A topic name must start
// with "<account>." and have content after the dot. The operator
// (account == "") may create any well-formed name — internal topics
// and ops-owned shared topics live in the empty-account namespace.
func enforceAccountNamespace(account, topicName string) error {
	if account == "" {
		return nil
	}
	prefix := account + "."
	if !strings.HasPrefix(topicName, prefix) || len(topicName) == len(prefix) {
		return fmt.Errorf("topic name must start with %q", prefix)
	}
	return nil
}

// handleClusterMembers reports the current Raft membership. Available
// on every node — followers don't redirect.
func (s *Server) handleClusterMembers(reqID uint32, body []byte, w io.Writer) error {
	_, err := proto.DecodeClusterMembersRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpClusterMembers, reqID, proto.StatusInvalidRequest, err.Error())
	}
	cluster := s.core.Cluster()
	if cluster == nil {
		return proto.WriteResponse(w, proto.OpClusterMembers, reqID, proto.StatusOK,
			proto.ClusterMembersResponse{}.Encode())
	}
	peers := cluster.Members()
	out := proto.ClusterMembersResponse{
		Members: make([]proto.ClusterMember, 0, len(peers)),
	}
	for _, p := range peers {
		out.Members = append(out.Members, proto.ClusterMember{ID: p.ID, Addr: p.Addr})
	}
	return proto.WriteResponse(w, proto.OpClusterMembers, reqID, proto.StatusOK, out.Encode())
}

// handleAddVoter is leader-only. Followers redirect via StatusNotLeader
// so the SDK can re-dial the leader. Cluster ops require the bare-verb
// admin scope (resource = "") since they don't target a specific topic.
func (s *Server) handleAddVoter(p auth.Principal, reqID uint32, body []byte, w io.Writer) error {
	if err := s.authorize(p, auth.ActionAdmin, ""); err != nil {
		return proto.WriteErrorResponse(w, proto.OpAddVoter, reqID, proto.StatusForbidden, err.Error())
	}
	req, err := proto.DecodeAddVoterRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpAddVoter, reqID, proto.StatusInvalidRequest, err.Error())
	}
	cl := s.core.Cluster()
	if cl == nil {
		return proto.WriteErrorResponse(w, proto.OpAddVoter, reqID, proto.StatusInvalidRequest,
			"broker is not part of a cluster")
	}
	if !cl.IsLeader() {
		return proto.WriteErrorResponse(w, proto.OpAddVoter, reqID, proto.StatusNotLeader, cl.LeaderWireAddr())
	}
	if err := cl.AddVoter(cluster.Peer{ID: req.ID, Addr: req.Addr}); err != nil {
		return proto.WriteErrorResponse(w, proto.OpAddVoter, reqID, proto.StatusInternal, err.Error())
	}
	return proto.WriteResponse(w, proto.OpAddVoter, reqID, proto.StatusOK, nil)
}

// handleRemoveVoter is leader-only. Cluster ops require the bare-verb
// admin scope (resource = "").
func (s *Server) handleRemoveVoter(p auth.Principal, reqID uint32, body []byte, w io.Writer) error {
	if err := s.authorize(p, auth.ActionAdmin, ""); err != nil {
		return proto.WriteErrorResponse(w, proto.OpRemoveVoter, reqID, proto.StatusForbidden, err.Error())
	}
	req, err := proto.DecodeRemoveVoterRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpRemoveVoter, reqID, proto.StatusInvalidRequest, err.Error())
	}
	cl := s.core.Cluster()
	if cl == nil {
		return proto.WriteErrorResponse(w, proto.OpRemoveVoter, reqID, proto.StatusInvalidRequest,
			"broker is not part of a cluster")
	}
	if !cl.IsLeader() {
		return proto.WriteErrorResponse(w, proto.OpRemoveVoter, reqID, proto.StatusNotLeader, cl.LeaderWireAddr())
	}
	if err := cl.RemoveVoter(req.ID); err != nil {
		return proto.WriteErrorResponse(w, proto.OpRemoveVoter, reqID, proto.StatusInternal, err.Error())
	}
	return proto.WriteResponse(w, proto.OpRemoveVoter, reqID, proto.StatusOK, nil)
}

func (s *Server) handleHighWater(reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeHighWaterRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpHighWater, reqID, proto.StatusInvalidRequest, err.Error())
	}
	pref := proto.PartitionRef{Topic: req.Topic, Index: req.Partition}
	hw, err := s.core.HighWater(context.Background(), pref)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpHighWater, reqID, classifyBrokerError(err), err.Error())
	}
	return proto.WriteResponse(w, proto.OpHighWater, reqID, proto.StatusOK,
		proto.HighWaterResponse{HighWater: hw}.Encode())
}

func (s *Server) handleCreateTopic(p auth.Principal, reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeCreateTopicRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpCreateTopic, reqID, proto.StatusInvalidRequest, err.Error())
	}
	if err := s.authorize(p, auth.ActionAdmin, req.Name); err != nil {
		return proto.WriteErrorResponse(w, proto.OpCreateTopic, reqID, proto.StatusForbidden, err.Error())
	}
	if err := enforceAccountNamespace(p.Account, req.Name); err != nil {
		return proto.WriteErrorResponse(w, proto.OpCreateTopic, reqID, proto.StatusForbidden, err.Error())
	}
	if err := s.enforceAccountLimits(p.Account, req.PartitionCount); err != nil {
		return proto.WriteErrorResponse(w, proto.OpCreateTopic, reqID, proto.StatusForbidden, err.Error())
	}
	// Server-authoritative: the Principal's account claim owns the
	// topic. Clients cannot assert ownership on the wire — the
	// CreateTopicRequest has no Account field.
	err = s.core.CreateTopic(topic.Spec{
		Name:           req.Name,
		PartitionCount: req.PartitionCount,
		RetentionMs:    req.RetentionMs,
		SegmentBytes:   req.SegmentBytes,
		Account:        p.Account,
		Compacted:      req.Compacted,
	})
	if err != nil {
		return s.respondError(w, proto.OpCreateTopic, reqID, err)
	}
	s.recordTopicEvent(context.Background(), p, audit.EventTypeTopicCreated, "create", req.Name, map[string]any{
		"partitions":   req.PartitionCount,
		"retention_ms": req.RetentionMs,
	})
	return proto.WriteResponse(w, proto.OpCreateTopic, reqID, proto.StatusOK, nil)
}

func (s *Server) handleUpdateTopicConfig(p auth.Principal, reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeUpdateTopicConfigRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpUpdateTopicConfig, reqID, proto.StatusInvalidRequest, err.Error())
	}
	if err := s.authorize(p, auth.ActionAdmin, req.Name); err != nil {
		return proto.WriteErrorResponse(w, proto.OpUpdateTopicConfig, reqID, proto.StatusForbidden, err.Error())
	}
	if err := s.core.UpdateTopicConfig(req.Name, req.RetentionMs, req.SegmentBytes); err != nil {
		return s.respondError(w, proto.OpUpdateTopicConfig, reqID, err)
	}
	return proto.WriteResponse(w, proto.OpUpdateTopicConfig, reqID, proto.StatusOK, nil)
}

func (s *Server) handleDeleteTopic(p auth.Principal, reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeDeleteTopicRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpDeleteTopic, reqID, proto.StatusInvalidRequest, err.Error())
	}
	if err := s.authorize(p, auth.ActionAdmin, req.Name); err != nil {
		return proto.WriteErrorResponse(w, proto.OpDeleteTopic, reqID, proto.StatusForbidden, err.Error())
	}
	if err := s.core.DeleteTopic(req.Name); err != nil {
		return s.respondError(w, proto.OpDeleteTopic, reqID, err)
	}
	s.recordTopicEvent(context.Background(), p, audit.EventTypeTopicDeleted, "delete", req.Name, nil)
	return proto.WriteResponse(w, proto.OpDeleteTopic, reqID, proto.StatusOK, nil)
}

func (s *Server) handleListTopics(p auth.Principal, reqID uint32, w io.Writer) error {
	all := s.core.Registry().List()
	visible := make([]proto.TopicConfig, 0, len(all))
	for _, cfg := range all {
		if accountVisibleTo(p.Account, cfg.Account) {
			visible = append(visible, cfg)
		}
	}
	return proto.WriteResponse(w, proto.OpListTopics, reqID, proto.StatusOK,
		proto.ListTopicsResponse{Topics: visible}.Encode())
}

func (s *Server) handleListGroups(reqID uint32, _ []byte, w io.Writer) error {
	mgr := s.core.Groups()
	if mgr == nil {
		return proto.WriteResponse(w, proto.OpListGroups, reqID, proto.StatusOK,
			proto.ListGroupsResponse{}.Encode())
	}
	summaries := mgr.List()
	out := make([]proto.GroupSummary, len(summaries))
	for i, g := range summaries {
		out[i] = proto.GroupSummary{
			Name: g.Name, Generation: g.Generation,
			MemberCount: g.MemberCount, Topics: g.Topics,
		}
	}
	return proto.WriteResponse(w, proto.OpListGroups, reqID, proto.StatusOK,
		proto.ListGroupsResponse{Groups: out}.Encode())
}

func (s *Server) handleClusterStatus(reqID uint32, _ []byte, w io.Writer) error {
	cl := s.core.Cluster()
	if cl == nil {
		// Non-clustered broker reports an empty status — caller
		// surfaces that as "not part of a cluster."
		return proto.WriteResponse(w, proto.OpClusterStatus, reqID, proto.StatusOK,
			proto.ClusterStatusResponse{}.Encode())
	}
	return proto.WriteResponse(w, proto.OpClusterStatus, reqID, proto.StatusOK,
		proto.ClusterStatusResponse{
			NodeID:     cl.NodeID(),
			IsLeader:   cl.IsLeader(),
			LeaderID:   cl.LeaderID(),
			LeaderAddr: cl.LeaderAddr(),
		}.Encode())
}

func (s *Server) handleDescribeGroup(reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeDescribeGroupRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpDescribeGroup, reqID, proto.StatusInvalidRequest, err.Error())
	}
	mgr := s.core.Groups()
	if mgr == nil {
		return proto.WriteErrorResponse(w, proto.OpDescribeGroup, reqID, proto.StatusUnknownMember,
			"server has no group manager")
	}
	details, err := mgr.Describe(req.Group)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpDescribeGroup, reqID, proto.StatusUnknownMember, err.Error())
	}
	members := make([]proto.MemberAssignment, len(details.Members))
	for i, m := range details.Members {
		members[i] = proto.MemberAssignment{
			MemberID:   m.MemberID,
			Partitions: append([]proto.PartitionRef(nil), m.Partitions...),
		}
	}
	return proto.WriteResponse(w, proto.OpDescribeGroup, reqID, proto.StatusOK,
		proto.DescribeGroupResponse{
			Name: details.Name, Generation: details.Generation,
			Topics: details.Topics, Members: members,
		}.Encode())
}

func (s *Server) handleListGroupOffsets(reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeListGroupOffsetsRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpListGroupOffsets, reqID, proto.StatusInvalidRequest, err.Error())
	}
	mgr := s.core.Groups()
	if mgr == nil {
		return proto.WriteResponse(w, proto.OpListGroupOffsets, reqID, proto.StatusOK,
			proto.ListGroupOffsetsResponse{}.Encode())
	}
	committed := mgr.ListOffsets(req.Group)
	entries := make([]proto.GroupOffsetEntry, 0, len(committed))
	for _, e := range committed {
		hw, err := s.core.HighWater(context.Background(), proto.PartitionRef{Topic: e.Topic, Index: e.Partition})
		if err != nil {
			// Topic likely deleted out from under the commit record; surface
			// with HighWater=NoOffset so the operator sees the gap rather
			// than the call failing.
			hw = -1
		}
		entries = append(entries, proto.GroupOffsetEntry{
			Topic:     e.Topic,
			Partition: e.Partition,
			Committed: e.Offset,
			HighWater: hw,
		})
	}
	return proto.WriteResponse(w, proto.OpListGroupOffsets, reqID, proto.StatusOK,
		proto.ListGroupOffsetsResponse{Entries: entries}.Encode())
}

func (s *Server) handleDeleteGroup(reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeDeleteGroupRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpDeleteGroup, reqID, proto.StatusInvalidRequest, err.Error())
	}
	mgr := s.core.Groups()
	if mgr == nil {
		return proto.WriteErrorResponse(w, proto.OpDeleteGroup, reqID, proto.StatusUnknownMember,
			"server has no group manager")
	}
	if err := mgr.Delete(req.Group); err != nil {
		// ErrUnknownGroup → StatusUnknownMember; anything else →
		// StatusInternal so the operator distinguishes "name was
		// wrong" from "broker had a problem".
		if errors.Is(err, groups.ErrUnknownGroup) {
			return proto.WriteErrorResponse(w, proto.OpDeleteGroup, reqID, proto.StatusUnknownMember, err.Error())
		}
		return proto.WriteErrorResponse(w, proto.OpDeleteGroup, reqID, proto.StatusInternal, err.Error())
	}
	return proto.WriteResponse(w, proto.OpDeleteGroup, reqID, proto.StatusOK, nil)
}

func (s *Server) handleCommit(reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeCommitRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpCommit, reqID, proto.StatusInvalidRequest, err.Error())
	}
	mgr := s.core.Groups()
	if mgr == nil {
		return proto.WriteResponse(w, proto.OpCommit, reqID, proto.StatusOK, nil)
	}
	if err := mgr.Commit(req.Group, req.Topic, req.Partition, req.Offset); err != nil {
		return proto.WriteErrorResponse(w, proto.OpCommit, reqID, proto.StatusInternal, err.Error())
	}
	return proto.WriteResponse(w, proto.OpCommit, reqID, proto.StatusOK, nil)
}

func (s *Server) handleJoinGroup(reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeJoinGroupRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpJoinGroup, reqID, proto.StatusInvalidRequest, err.Error())
	}
	mgr := s.core.Groups()
	if mgr == nil {
		return proto.WriteErrorResponse(w, proto.OpJoinGroup, reqID, proto.StatusInvalidRequest,
			"server has no group manager")
	}
	res, err := mgr.Join(req.Group, req.MemberID, req.Topics)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpJoinGroup, reqID, classifyBrokerError(err), err.Error())
	}
	resp := proto.JoinGroupResponse{
		MemberID:    res.MemberID,
		Generation:  res.Generation,
		Assignments: make([]proto.AssignmentEntry, 0, len(res.Assignments)),
	}
	for _, a := range res.Assignments {
		resp.Assignments = append(resp.Assignments, proto.AssignmentEntry{
			Topic:           a.Partition.Topic,
			Partition:       a.Partition.Index,
			CommittedOffset: a.CommittedOffset,
		})
	}
	return proto.WriteResponse(w, proto.OpJoinGroup, reqID, proto.StatusOK, resp.Encode())
}

func (s *Server) handleHeartbeat(reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeHeartbeatRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpHeartbeat, reqID, proto.StatusInvalidRequest, err.Error())
	}
	mgr := s.core.Groups()
	if mgr == nil {
		return proto.WriteErrorResponse(w, proto.OpHeartbeat, reqID, proto.StatusInvalidRequest,
			"server has no group manager")
	}

	// MaxWaitMs > 0 enables the server-push long-poll: the call blocks
	// until the group rebalances or the deadline elapses. The wait is
	// bounded by serverHeartbeatWaitCap so a misbehaving client can't
	// pin a goroutine indefinitely; legitimate SDKs request waits in
	// the sub-second range.
	wait := time.Duration(req.MaxWaitMs) * time.Millisecond
	if wait > serverHeartbeatWaitCap {
		wait = serverHeartbeatWaitCap
	}

	var res groups.HeartbeatResult
	if wait > 0 {
		res, err = mgr.HeartbeatWait(s.ctx, req.Group, req.MemberID, req.Generation, wait)
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			// Server is shutting down (or ctx cancelled mid-wait). Treat
			// as a no-rebalance response so the SDK can decide whether
			// to reconnect; the conn close that follows will surface
			// the real failure.
			return proto.WriteResponse(w, proto.OpHeartbeat, reqID, proto.StatusOK,
				proto.HeartbeatResponse{}.Encode())
		}
	} else {
		res, err = mgr.Heartbeat(req.Group, req.MemberID, req.Generation)
	}
	if err != nil {
		// Unknown member is reported as RebalanceNeeded so the SDK rejoins.
		return proto.WriteErrorResponse(w, proto.OpHeartbeat, reqID, proto.StatusUnknownMember, err.Error())
	}
	return proto.WriteResponse(w, proto.OpHeartbeat, reqID, proto.StatusOK,
		proto.HeartbeatResponse{RebalanceNeeded: res.RebalanceNeeded}.Encode())
}

// serverHeartbeatWaitCap is the upper bound on how long the server
// will hold a long-poll heartbeat. Caps client-supplied MaxWaitMs so
// a stale or buggy SDK can't pin a goroutine for hours.
const serverHeartbeatWaitCap = 30 * time.Second

func (s *Server) handleListSegments(reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeListSegmentsRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpListSegments, reqID, proto.StatusInvalidRequest, err.Error())
	}
	infos, err := s.core.ListSegments(s.ctx, proto.PartitionRef{
		Topic: req.Topic,
		Index: req.Partition,
	})
	if err != nil {
		return s.respondError(w, proto.OpListSegments, reqID, err)
	}
	wireInfos := make([]proto.SegmentInfo, len(infos))
	for i, in := range infos {
		wireInfos[i] = proto.SegmentInfo{Base: in.Base, LogSize: in.LogSize, IdxSize: in.IdxSize}
	}
	return proto.WriteResponse(w, proto.OpListSegments, reqID, proto.StatusOK,
		proto.ListSegmentsResponse{Segments: wireInfos}.Encode())
}

// segmentChunkServerCap caps the per-call payload of
// FetchSegmentChunk so a malicious or buggy client can't ask for
// gigabytes in one round-trip and exhaust broker memory. Legitimate
// SDKs request chunks well below this.
const segmentChunkServerCap = 4 << 20 // 4 MiB

func (s *Server) handleFetchSegmentChunk(reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeFetchSegmentChunkRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpFetchSegmentChunk, reqID, proto.StatusInvalidRequest, err.Error())
	}
	max := int(req.MaxBytes)
	if max <= 0 || max > segmentChunkServerCap {
		max = segmentChunkServerCap
	}
	bytes, err := s.core.FetchSegmentChunk(s.ctx,
		proto.PartitionRef{Topic: req.Topic, Index: req.Partition},
		req.Base, log.SegmentKind(req.Kind), req.Offset, max)
	if err != nil {
		return s.respondError(w, proto.OpFetchSegmentChunk, reqID, err)
	}
	return proto.WriteResponse(w, proto.OpFetchSegmentChunk, reqID, proto.StatusOK,
		proto.FetchSegmentChunkResponse{Bytes: bytes}.Encode())
}

func (s *Server) handleProduceBatch(p auth.Principal, reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeProduceBatchRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpProduceBatch, reqID, proto.StatusInvalidRequest, err.Error())
	}
	if err := s.authorize(p, auth.ActionProduce, req.Topic); err != nil {
		return proto.WriteErrorResponse(w, proto.OpProduceBatch, reqID, proto.StatusForbidden, err.Error())
	}
	if len(req.Records) == 0 {
		return proto.WriteResponse(w, proto.OpProduceBatch, reqID, proto.StatusOK,
			proto.ProduceBatchResponse{}.Encode())
	}
	var totalBytes int64
	for _, r := range req.Records {
		totalBytes += int64(len(r.Value))
	}
	if limiter := s.limiterFor(p.Subject); limiter != nil {
		if !limiter.take(totalBytes) {
			return proto.WriteErrorResponse(w, proto.OpProduceBatch, reqID, proto.StatusRateLimited,
				"produce quota exceeded")
		}
	}
	if limiter := s.accountLimiterFor(p.Account); limiter != nil {
		if !limiter.take(totalBytes) {
			return proto.WriteErrorResponse(w, proto.OpProduceBatch, reqID, proto.StatusRateLimited,
				"account produce quota exceeded")
		}
	}
	pref := proto.PartitionRef{Topic: req.Topic, Index: req.Partition}
	ctx := auth.WithPrincipal(context.Background(), p)
	baseOffset, err := s.core.PublishBatch(ctx, pref, req.Records)
	if err != nil {
		return s.respondError(w, proto.OpProduceBatch, reqID, err)
	}
	return proto.WriteResponse(w, proto.OpProduceBatch, reqID, proto.StatusOK,
		proto.ProduceBatchResponse{BaseOffset: baseOffset, Count: int32(len(req.Records))}.Encode())
}

func (s *Server) handleSync(reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeSyncRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpSync, reqID, proto.StatusInvalidRequest, err.Error())
	}
	pref := proto.PartitionRef{Topic: req.Topic, Index: req.Partition}
	if err := s.core.Sync(context.Background(), pref); err != nil {
		return s.respondError(w, proto.OpSync, reqID, err)
	}
	return proto.WriteResponse(w, proto.OpSync, reqID, proto.StatusOK, nil)
}

func (s *Server) handleLeaveGroup(reqID uint32, body []byte, w io.Writer) error {
	req, err := proto.DecodeLeaveGroupRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpLeaveGroup, reqID, proto.StatusInvalidRequest, err.Error())
	}
	mgr := s.core.Groups()
	if mgr == nil {
		return proto.WriteResponse(w, proto.OpLeaveGroup, reqID, proto.StatusOK, nil)
	}
	if err := mgr.Leave(req.Group, req.MemberID); err != nil {
		return proto.WriteErrorResponse(w, proto.OpLeaveGroup, reqID, proto.StatusInternal, err.Error())
	}
	return proto.WriteResponse(w, proto.OpLeaveGroup, reqID, proto.StatusOK, nil)
}

// classifyBrokerError maps internal broker errors to wire status codes.
// The match is by substring so callers don't depend on sentinel-error
// import paths from the internal packages.
func classifyBrokerError(err error) proto.Status {
	msg := err.Error()
	switch {
	case strings.Contains(msg, "already exists"):
		return proto.StatusTopicExists
	case strings.Contains(msg, "not found"):
		return proto.StatusUnknownTopic
	case strings.Contains(msg, "out of range"):
		return proto.StatusInvalidPartition
	default:
		return proto.StatusInternal
	}
}
