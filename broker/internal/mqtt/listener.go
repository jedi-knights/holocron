package mqtt

import (
	"bufio"
	"context"
	cryptorand "crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/pubsub"
	"github.com/jedi-knights/holocron/broker/internal/session"
)

// ListenOption configures a Listener.Listen call.
type ListenOption func(*listenOpts)

type listenOpts struct {
	tlsConfig *tls.Config
}

// WithTLS wraps the listener in TLS using the supplied config. A nil
// cfg is a no-op. Mirrors the native wire's server.WithTLS so the
// same *tls.Config built for the native listener can serve MQTT on
// a different port (conventional 8883 / 1883+1).
func WithTLS(cfg *tls.Config) ListenOption {
	return func(o *listenOpts) { o.tlsConfig = cfg }
}

// Listener is the MQTT 5.0 TCP front door. It accepts connections,
// enforces the CONNECT → CONNACK handshake, and dispatches PUBLISH /
// SUBSCRIBE / UNSUBSCRIBE / PINGREQ frames through the shared
// pubsub.Router + session.Store that the native-wire tier already
// uses (ADR-0004: one topic namespace across all wire adapters).
//
// One Listener per broker process. The TCP accept loop runs in its
// own goroutine; each accepted conn spawns one more goroutine that
// runs the frame state machine.
type Listener struct {
	sessions *session.Store
	// router is the pub/sub fan-out tree every MQTT PUBLISH lands
	// in and every MQTT SUBSCRIBE registers against. Nil disables
	// pub/sub routing — SUBSCRIBE/PUBLISH return the client a
	// protocol error so misconfigurations surface loudly.
	router *pubsub.Router

	mu        sync.Mutex
	listener  net.Listener
	conns     map[net.Conn]struct{}
	closing   bool
	ctx       context.Context
	cancelCtx context.CancelFunc
	wg        sync.WaitGroup

	// Session-takeover plumbing (slice 13). Maps ClientID → the
	// currently-attached conn + a done channel that teardownConn
	// closes. A second CONNECT with the same ClientID uses this
	// to close the prior conn and wait for its teardown before
	// Acquiring the session for itself (Section 4.13.2.1).
	ownersMu sync.Mutex
	owners   map[string]*connOwner

	// pendingWillsMu / pendingWills tracks Will-delay timers
	// armed when a conn disconnects with Will Delay Interval > 0
	// (slice 25). A later CONNECT with the same ClientID cancels
	// the pending publish per Section 3.1.3.2.2 — the client has
	// come back inside the window so there's no "left the house"
	// signal to broadcast.
	pendingWillsMu sync.Mutex
	pendingWills   map[string]*time.Timer

	// authFn is the optional UserName/Password validator installed
	// via SetAuth. Nil admits every CONNECT.
	authFn AuthFunc

	// connectedCount tracks the number of currently-attached MQTT
	// conns for the $SYS/broker/clients/connected observability
	// topic (slice 36). Incremented after a successful handshake,
	// decremented in teardownConn.
	connectedCount atomic.Int64

	// totalConnects is a monotonic counter of successful CONNECTs
	// (post-handshake) backing the $SYS/broker/clients/total
	// observability topic (slice 38). Never decrements — the
	// mosquitto convention treats it as "cumulative sessions
	// observed since broker start."
	totalConnects atomic.Int64

	// maxConnected is the high-watermark of connectedCount —
	// peak concurrent fully-attached conns observed since the
	// broker started. Backs $SYS/broker/clients/maximum (slice
	// 39). Updated via compare-and-swap after each handshake so
	// two concurrent CONNECTs cannot race the watermark down.
	maxConnected atomic.Int64

	// messagesReceived is a monotonic counter of PUBLISH frames
	// arriving from clients, backing the $SYS/broker/messages/
	// received observability topic (slice 40). Incremented at
	// the state-machine dispatch site before decode so operators
	// see ingress rate independent of validity.
	messagesReceived atomic.Int64

	// messagesSent is a monotonic counter of PUBLISH frames the
	// broker writes toward clients (fan-out + QoS-1 redelivery),
	// backing the $SYS/broker/messages/sent observability topic
	// (slice 41). The delta across a tick window is the egress
	// rate the operator sees on their dashboard.
	messagesSent atomic.Int64

	// subscriptionCount tracks the total active subscription
	// records held across all conns (one record per
	// filter-per-conn) backing the $SYS/broker/subscriptions/
	// count observability topic (slice 42). Incremented on each
	// fresh SUBSCRIBE filter, decremented on UNSUBSCRIBE and in
	// bulk on teardownConn. A SUBSCRIBE that replaces an existing
	// filter is net-zero.
	subscriptionCount atomic.Int64

	// bytesReceived / bytesSent are the byte-level counterparts
	// to messages/{received,sent}, backing $SYS/broker/bytes/*
	// (slice 44). Counts every MQTT packet's on-wire bytes
	// (fixed header + variable header + payload), so a reader's
	// delta across a tick window is the total MQTT ingress /
	// egress rate, not just PUBLISH payload. bytesReceived is
	// bumped per-frame in handleConn's read loop; bytesSent is
	// bumped inside connState.send so every write site
	// participates without threading.
	bytesReceived atomic.Int64
	bytesSent     atomic.Int64

	// wsServers tracks HTTP servers running under ListenWebSocket
	// (slice 46) so Close can call Shutdown on each and the
	// upgraded conns are drained via the usual l.conns tracking.
	wsServers []*http.Server

	// startedAt is the wall-clock timestamp Listen bound a socket,
	// used by the $SYS/broker/uptime observability topic (slice 37)
	// to publish elapsed seconds on each sysStatsLoop tick. Zero
	// before Listen is called.
	startedAt time.Time

	// defaultSessionExpiry is the fallback used when a CONNECT
	// packet omits the Session Expiry Interval property — this is
	// the server-side knob that controls how long a QoS 1
	// subscriber's buffer survives disconnect. Mirrors the
	// pub/sub-layer default from M3 slice 3.
	defaultSessionExpiry time.Duration
}

// connOwner tracks one actively-attached MQTT client so a later
// CONNECT with the same ClientID can kick the prior owner cleanly.
// done is closed by teardownConn once the old handler has fully
// unwound (router subs released, session.Release called, Will
// delivered if applicable).
type connOwner struct {
	conn net.Conn
	done chan struct{}
}

// protocolError is an error that carries an MQTT 5.0 Reason Code
// so handleConn can emit a server-initiated DISCONNECT with the
// right diagnostic before closing the socket (Section 3.14.2.2).
// Handler helpers return this when they detect a specific
// protocol violation; generic errors fall through to
// ReasonUnspecifiedError.
type protocolError struct {
	reason ReasonCode
	msg    string
}

func (e *protocolError) Error() string { return e.msg }

// newProtoError constructs a protocolError with a reason + message.
func newProtoError(reason ReasonCode, format string, args ...interface{}) error {
	return &protocolError{reason: reason, msg: fmt.Sprintf(format, args...)}
}

// reasonOf extracts the Reason Code from a handler error. Unknown
// errors default to ReasonUnspecifiedError so the client at least
// sees a definite close signal rather than a silent TCP RST.
func reasonOf(err error) ReasonCode {
	var pe *protocolError
	if errors.As(err, &pe) {
		return pe.reason
	}
	return ReasonUnspecifiedError
}

// SetRouter wires a pub/sub router into the listener so MQTT
// PUBLISH fan out and SUBSCRIBE registrations route through the
// same broker-wide namespace as the native wire. Call once at
// startup before Listen.
func (l *Listener) SetRouter(r *pubsub.Router) {
	l.router = r
}

// AuthFunc validates a CONNECT's UserName + Password (MQTT 5.0
// Sections 3.1.3.5–6). Return ok=true to admit the client, false
// to reject with reason. A nil AuthFunc (the default) admits every
// CONNECT regardless of UserName/Password presence — matches the
// no-auth path the native wire's AnonymousVerifier takes.
//
// Called after the handshake has validated the protocol version
// and ClientID, so the credential fields are already extracted
// from the CONNECT payload.
type AuthFunc func(clientID, username string, password []byte) (ok bool, reason ReasonCode)

// SetAuth installs the UserName/Password validator. Pass nil to
// restore the admit-all default.
func (l *Listener) SetAuth(fn AuthFunc) {
	l.authFn = fn
}

// NewListener returns an unstarted Listener wired to sessions. Call
// Listen to bind an address and start the accept loop; call Close to
// stop accepting + shut down live conns.
func NewListener(sessions *session.Store) *Listener {
	ctx, cancel := context.WithCancel(context.Background())
	return &Listener{
		sessions:             sessions,
		conns:                make(map[net.Conn]struct{}),
		owners:               make(map[string]*connOwner),
		pendingWills:         make(map[string]*time.Timer),
		ctx:                  ctx,
		cancelCtx:            cancel,
		defaultSessionExpiry: time.Hour,
	}
}

// Listen binds to addr and begins accepting connections. Returns the
// actual listening net.Addr so tests can pick :0 and observe the
// allocated port. Safe to call once per Listener; subsequent calls
// error.
//
// Options: WithTLS(cfg) wraps the listener in TLS with cfg.
func (l *Listener) Listen(addr string, opts ...ListenOption) (net.Addr, error) {
	cfg := listenOpts{}
	for _, o := range opts {
		o(&cfg)
	}
	l.mu.Lock()
	if l.listener != nil {
		l.mu.Unlock()
		return nil, errors.New("mqtt: listener already started")
	}
	var (
		nl  net.Listener
		err error
	)
	if cfg.tlsConfig != nil {
		nl, err = tls.Listen("tcp", addr, cfg.tlsConfig)
	} else {
		nl, err = net.Listen("tcp", addr)
	}
	if err != nil {
		l.mu.Unlock()
		return nil, fmt.Errorf("mqtt: listen %s: %w", addr, err)
	}
	l.listener = nl
	l.startedAt = time.Now()
	l.mu.Unlock()

	// Publish $SYS/broker/version retained so operator clients
	// subscribing to $SYS/# at any later time see the broker's
	// advertised version (Section 4.7.2; slice 35). No-op when
	// no router is wired (SetRouter not called).
	if l.router != nil {
		_, _ = l.router.PublishRetained(sysVersionTopic, []byte(BrokerVersionString))
		// Kick off the periodic $SYS stats publisher. Publishes
		// immediately so a $SYS/# subscriber sees the current
		// clients/connected and uptime snapshot before the first
		// tick, then every sysStatsTickInterval thereafter.
		l.wg.Add(1)
		go l.sysStatsLoop()
	}

	l.wg.Add(1)
	go l.acceptLoop(nl)
	return nl.Addr(), nil
}

// publishConnectedCount re-publishes $SYS/broker/clients/connected
// with the current count as a retained ASCII decimal payload. Safe
// to call from any goroutine; routes through the router when it is
// non-nil (direct-wired listeners without a router skip the metric).
func (l *Listener) publishConnectedCount() {
	if l.router == nil {
		return
	}
	n := l.connectedCount.Load()
	_, _ = l.router.PublishRetained(sysClientsConnectedTopic, []byte(strconv.FormatInt(n, 10)))
}

// publishTotalConnects re-publishes $SYS/broker/clients/total
// with the cumulative CONNECT count as a retained ASCII-decimal
// payload. Safe to call from any goroutine; no-op when no router
// is wired. Called on every successful CONNECT so late $SYS/#
// subscribers see the current total without waiting for a tick.
func (l *Listener) publishTotalConnects() {
	if l.router == nil {
		return
	}
	n := l.totalConnects.Load()
	_, _ = l.router.PublishRetained(sysClientsTotalTopic, []byte(strconv.FormatInt(n, 10)))
}

// raiseMaxConnected advances maxConnected to current if current
// exceeds the stored value. Uses compare-and-swap so two
// concurrent handshakes cannot race the watermark down.
func (l *Listener) raiseMaxConnected(current int64) {
	for {
		peak := l.maxConnected.Load()
		if current <= peak {
			return
		}
		if l.maxConnected.CompareAndSwap(peak, current) {
			return
		}
	}
}

// publishMaxConnected re-publishes $SYS/broker/clients/maximum
// with the peak-concurrent watermark as a retained ASCII-decimal
// payload. Safe to call from any goroutine; no-op when no router
// is wired.
func (l *Listener) publishMaxConnected() {
	if l.router == nil {
		return
	}
	n := l.maxConnected.Load()
	_, _ = l.router.PublishRetained(sysClientsMaximumTopic, []byte(strconv.FormatInt(n, 10)))
}

// publishMessagesReceived re-publishes $SYS/broker/messages/received
// with the cumulative ingress PUBLISH count as a retained ASCII-
// decimal payload. Tick-only — the hot path only bumps the counter
// so a high PUBLISH rate does not fan out stats-publishes.
func (l *Listener) publishMessagesReceived() {
	if l.router == nil {
		return
	}
	n := l.messagesReceived.Load()
	_, _ = l.router.PublishRetained(sysMessagesReceivedTopic, []byte(strconv.FormatInt(n, 10)))
}

// publishMessagesSent re-publishes $SYS/broker/messages/sent with
// the cumulative egress PUBLISH count (fan-out + redelivery) as a
// retained ASCII-decimal payload. Tick-only, same reasoning as
// publishMessagesReceived.
func (l *Listener) publishMessagesSent() {
	if l.router == nil {
		return
	}
	n := l.messagesSent.Load()
	_, _ = l.router.PublishRetained(sysMessagesSentTopic, []byte(strconv.FormatInt(n, 10)))
}

// publishSubscriptionCount re-publishes $SYS/broker/subscriptions/
// count with the current active-subscription count as a retained
// ASCII-decimal payload. Tick-only — SUBSCRIBE and UNSUBSCRIBE
// paths only bump the counter so a high churn rate does not fan
// out a stats-publish per operation.
func (l *Listener) publishSubscriptionCount() {
	if l.router == nil {
		return
	}
	n := l.subscriptionCount.Load()
	_, _ = l.router.PublishRetained(sysSubscriptionsCountTopic, []byte(strconv.FormatInt(n, 10)))
}

// publishRetainedCount re-publishes $SYS/broker/retained/count with
// the current router retained-store size as a retained ASCII-
// decimal payload. Tick-only — the source of truth is the router's
// retained map, which already runs under its own write lock on
// every PublishRetained, so adding per-publish stats fan-out would
// double the hot path cost.
func (l *Listener) publishRetainedCount() {
	if l.router == nil {
		return
	}
	n := l.router.RetainedCount()
	_, _ = l.router.PublishRetained(sysRetainedCountTopic, []byte(strconv.FormatInt(int64(n), 10)))
}

// publishBytesReceived re-publishes $SYS/broker/bytes/received with
// the cumulative on-wire ingress byte count as a retained ASCII-
// decimal payload. Tick-only — the read loop only bumps the
// counter so a high packet rate does not fan out stats-publishes.
func (l *Listener) publishBytesReceived() {
	if l.router == nil {
		return
	}
	n := l.bytesReceived.Load()
	_, _ = l.router.PublishRetained(sysBytesReceivedTopic, []byte(strconv.FormatInt(n, 10)))
}

// publishBytesSent re-publishes $SYS/broker/bytes/sent with the
// cumulative on-wire egress byte count as a retained ASCII-decimal
// payload. Tick-only, same reasoning as publishBytesReceived.
func (l *Listener) publishBytesSent() {
	if l.router == nil {
		return
	}
	n := l.bytesSent.Load()
	_, _ = l.router.PublishRetained(sysBytesSentTopic, []byte(strconv.FormatInt(n, 10)))
}

// publishUptime re-publishes $SYS/broker/uptime with elapsed
// whole seconds since Listen as a retained ASCII decimal payload.
// Safe to call from any goroutine; routes through the router when
// it is non-nil (direct-wired listeners without a router skip the
// metric) and when startedAt is set (post-Listen).
func (l *Listener) publishUptime() {
	if l.router == nil || l.startedAt.IsZero() {
		return
	}
	secs := int64(time.Since(l.startedAt) / time.Second)
	_, _ = l.router.PublishRetained(sysUptimeTopic, []byte(strconv.FormatInt(secs, 10)))
}

// sysStatsLoop periodically re-publishes the $SYS stats topics
// (clients/connected and uptime) on sysStatsTickInterval. The
// clients/connected metric is also published on every
// connect/disconnect transition so the retained snapshot is
// accurate between ticks; uptime is tick-only because it changes
// every second and only needs eventual-consistency semantics for
// a monitoring consumer. Exits when the listener's ctx is
// cancelled.
func (l *Listener) sysStatsLoop() {
	defer l.wg.Done()
	l.publishConnectedCount()
	l.publishTotalConnects()
	l.publishMaxConnected()
	l.publishMessagesReceived()
	l.publishMessagesSent()
	l.publishBytesReceived()
	l.publishBytesSent()
	l.publishSubscriptionCount()
	l.publishRetainedCount()
	l.publishUptime()
	t := time.NewTicker(sysStatsTickInterval)
	defer t.Stop()
	for {
		select {
		case <-l.ctx.Done():
			return
		case <-t.C:
			l.publishConnectedCount()
			l.publishTotalConnects()
			l.publishMaxConnected()
			l.publishMessagesReceived()
			l.publishMessagesSent()
			l.publishBytesReceived()
			l.publishBytesSent()
			l.publishSubscriptionCount()
			l.publishRetainedCount()
			l.publishUptime()
		}
	}
}

// Close stops accepting new connections, closes every live conn, and
// waits for every handler goroutine to exit. Idempotent.
func (l *Listener) Close() error {
	l.mu.Lock()
	if l.closing {
		l.mu.Unlock()
		return nil
	}
	l.closing = true
	nl := l.listener
	conns := make([]net.Conn, 0, len(l.conns))
	for c := range l.conns {
		conns = append(conns, c)
	}
	wsSrvs := l.wsServers
	l.wsServers = nil
	l.mu.Unlock()
	l.cancelCtx()
	if nl != nil {
		_ = nl.Close()
	}
	// Stop accepting new WebSocket Upgrade requests. Shutdown
	// closes the net.Listener each http.Server owns so its
	// goroutine exits via ErrServerClosed. The upgraded conns are
	// in l.conns above and already get Close'd below.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	for _, s := range wsSrvs {
		_ = s.Shutdown(shutdownCtx)
	}
	cancel()
	for _, c := range conns {
		_ = c.Close()
	}
	// Stop any outstanding Will-delay timers so their goroutines do
	// not fire a publish after the broker is torn down.
	l.pendingWillsMu.Lock()
	for id, t := range l.pendingWills {
		t.Stop()
		delete(l.pendingWills, id)
	}
	l.pendingWillsMu.Unlock()
	l.wg.Wait()
	return nil
}

// acceptLoop runs the net.Listener's Accept in a loop until the
// listener is closed. Each accepted conn gets its own goroutine.
func (l *Listener) acceptLoop(nl net.Listener) {
	defer l.wg.Done()
	for {
		conn, err := nl.Accept()
		if err != nil {
			l.mu.Lock()
			closing := l.closing
			l.mu.Unlock()
			if closing {
				return
			}
			// Transient accept errors are rare and non-fatal;
			// pause briefly so we do not spin.
			time.Sleep(50 * time.Millisecond)
			continue
		}
		l.mu.Lock()
		if l.closing {
			l.mu.Unlock()
			_ = conn.Close()
			return
		}
		l.conns[conn] = struct{}{}
		l.mu.Unlock()
		l.wg.Add(1)
		go l.handleConn(conn)
	}
}

// connState holds the per-connection subscription book-keeping that
// SUBSCRIBE/UNSUBSCRIBE mutate. Writes to the socket are serialised
// through writeMu so handler goroutines (one per registered filter)
// cannot interleave frame bytes with the main loop's responses.
//
// QoS 1 bookkeeping (slice 4): subQoS maps each filter to the QoS
// level the subscriber was granted so delivery can pick the right
// packet shape; outboundInflight tracks packet identifiers handed
// out to this subscriber that are still awaiting PUBACK; nextPktID
// is the monotonic allocator for those identifiers.
type connState struct {
	conn       net.Conn
	writeMu    sync.Mutex
	subs       map[string]*pubsub.Subscription
	subQoS     map[string]uint8
	subsMu     sync.Mutex
	clientID   string
	cleanStart bool

	// bytesSentCounter points at the Listener's bytesSent atomic
	// so every write site (there are 15+ state.send call sites
	// across handleConn and its helpers) participates in the
	// $SYS/broker/bytes/sent metric without plumbing a Listener
	// reference through every method. Nil-safe inside send.
	bytesSentCounter *atomic.Int64

	// Will message state (slice 10). Populated during handshake
	// from the CONNECT frame; publishWill on teardown fires it
	// unless clearedWill is true (a clean DISCONNECT arrived).
	// willDelayInterval delays the publish after disconnect
	// (slice 25); zero publishes immediately on teardown.
	willTopic         string
	willPayload       []byte
	willRetain        bool
	willDelayInterval uint32
	clearedWill       bool
	willMu            sync.Mutex

	inflightMu       sync.Mutex
	outboundInflight map[uint16]pendingDelivery
	nextPktID        uint16

	// qos2ReceivedMu guards qos2Received, the set of client-chosen
	// packet identifiers whose QoS-2 PUBLISH has arrived but whose
	// PUBREL has not. Entries are added on first PUBLISH, hit by
	// dedup on retry, and removed on PUBREL per ADR-0002.
	qos2ReceivedMu sync.Mutex
	qos2Received   map[uint16]struct{}

	// Topic Alias state (slice 14, inbound). Clients may register
	// a short uint16 alias for a topic name on their first
	// PUBLISH; later PUBLISHes with the same alias + empty topic
	// name resolve to the stored string. Section 3.3.2.3.4.
	// Zero-value alias is reserved and must be rejected.
	topicAliasMu sync.Mutex
	topicAliases map[uint16]string

	// Outbound-alias state (slice 15). clientTopicAliasMax is
	// the peer's declared Topic Alias Maximum from CONNECT; zero
	// disables outbound aliasing. outboundAliases maps topic →
	// assigned alias (stable for the conn's lifetime); nextAlias
	// is the monotonic counter capped at clientTopicAliasMax.
	outAliasMu          sync.Mutex
	clientTopicAliasMax uint16
	outboundAliases     map[string]uint16
	nextOutAlias        uint16
}

// serverTopicAliasMax caps the number of inbound aliases the
// server advertises to the client via CONNACK's Topic Alias Maximum.
// Clients must never use an alias above this value (Section
// 3.3.2.3.4).
const serverTopicAliasMax = 10

// serverMaxPacketSize caps the Remaining Length of any inbound
// MQTT packet (Section 3.2.2.3.6). Advertised on CONNACK; enforced
// before the body is allocated so an oversized frame does not
// trigger a large allocation.
const serverMaxPacketSize uint32 = 1 << 20 // 1 MiB

// serverReceiveMax caps concurrent inbound QoS 2 PUBLISHes per
// connection (Section 3.2.2.3.3). Advertised on CONNACK; enforced
// in handlePublish — a client that exceeds it has its conn closed
// with ReasonReceiveMaximumExceeded on the next DISCONNECT frame.
// Slice 20 keeps the conn-level cap only; a later slice may thread
// Receive Maximum per-session.
const serverReceiveMax uint16 = 128

// sysVersionTopic is the $SYS tree entry the listener publishes
// once on Listen so operator clients subscribed to $SYS/# can
// discover the broker's advertised version string (Section 4.7.2
// reserves $-prefixed topics for broker-internal use). Published
// retained so late subscribers see the value.
const sysVersionTopic = "$SYS/broker/version"

// SysVersionTopic returns the topic the broker publishes its
// version on. Exposed for tests + for dashboards that want to
// render the literal topic without magic-stringing it.
func SysVersionTopic() string { return sysVersionTopic }

// sysClientsConnectedTopic carries the current count of fully-
// attached MQTT connections (post-handshake, pre-teardown). The
// payload is the ASCII decimal representation so consumers can
// parse with strconv.Atoi without decoding binary.
const sysClientsConnectedTopic = "$SYS/broker/clients/connected"

// sysUptimeTopic carries whole seconds elapsed since the listener
// started accepting connections (slice 37). ASCII decimal for the
// same reason as clients/connected: human- and strconv-parseable.
const sysUptimeTopic = "$SYS/broker/uptime"

// sysClientsTotalTopic carries the cumulative count of successful
// CONNECTs since the broker started (slice 38). Monotonic counter
// — pairs with clients/connected (current gauge) to let operators
// derive churn from (total - connected) over a tick window.
const sysClientsTotalTopic = "$SYS/broker/clients/total"

// sysClientsMaximumTopic carries the high-watermark of
// concurrently-attached clients observed since the broker started
// (slice 39). Monotonic — only ever increases. Pairs with
// clients/connected for sizing capacity against observed peaks.
const sysClientsMaximumTopic = "$SYS/broker/clients/maximum"

// sysMessagesReceivedTopic carries the cumulative count of PUBLISH
// frames arriving from clients since the broker started (slice
// 40). Monotonic — operator-facing throughput signal. Delta
// across a tick window is the ingress rate.
const sysMessagesReceivedTopic = "$SYS/broker/messages/received"

// sysMessagesSentTopic carries the cumulative count of PUBLISH
// frames written toward clients (fan-out + QoS-1 redelivery)
// since the broker started (slice 41). Delta across a tick
// window is the egress rate.
const sysMessagesSentTopic = "$SYS/broker/messages/sent"

// sysSubscriptionsCountTopic carries the current count of active
// subscription records across all conns (slice 42). One record
// per filter-per-conn. Operators derive filter-level fan-out
// amplification from this against clients/connected.
const sysSubscriptionsCountTopic = "$SYS/broker/subscriptions/count"

// sysRetainedCountTopic carries the current count of topics
// holding a retained message (slice 43). Includes the $SYS/*
// retained topics the broker itself emits — mosquitto parity.
const sysRetainedCountTopic = "$SYS/broker/retained/count"

// sysBytesReceivedTopic and sysBytesSentTopic carry the cumulative
// on-wire byte counters across every MQTT packet type (not just
// PUBLISH), backing the $SYS/broker/bytes/* observability topics
// (slice 44). Delta across a tick window is the ingress / egress
// bandwidth. Counts fixed header + remaining-length bytes + payload.
const (
	sysBytesReceivedTopic = "$SYS/broker/bytes/received"
	sysBytesSentTopic     = "$SYS/broker/bytes/sent"
)

// sysStatsTickInterval is how often the listener republishes the
// $SYS stats topics (clients/connected, uptime). mosquitto's
// default is 10 s and matches operator expectations; a smaller
// value trades load for freshness.
const sysStatsTickInterval = 10 * time.Second

// SysClientsConnectedTopic returns the topic the broker publishes
// its connected-client count on.
func SysClientsConnectedTopic() string { return sysClientsConnectedTopic }

// SysUptimeTopic returns the topic the broker publishes its
// uptime (whole seconds since Listen) on.
func SysUptimeTopic() string { return sysUptimeTopic }

// SysClientsTotalTopic returns the topic the broker publishes
// its cumulative-CONNECT counter on.
func SysClientsTotalTopic() string { return sysClientsTotalTopic }

// SysClientsMaximumTopic returns the topic the broker publishes
// its peak-concurrent-clients watermark on.
func SysClientsMaximumTopic() string { return sysClientsMaximumTopic }

// SysMessagesReceivedTopic returns the topic the broker publishes
// its cumulative PUBLISH-received counter on.
func SysMessagesReceivedTopic() string { return sysMessagesReceivedTopic }

// SysMessagesSentTopic returns the topic the broker publishes its
// cumulative PUBLISH-sent counter on.
func SysMessagesSentTopic() string { return sysMessagesSentTopic }

// SysSubscriptionsCountTopic returns the topic the broker
// publishes its active-subscription count on.
func SysSubscriptionsCountTopic() string { return sysSubscriptionsCountTopic }

// SysRetainedCountTopic returns the topic the broker publishes
// its retained-messages count on.
func SysRetainedCountTopic() string { return sysRetainedCountTopic }

// SysBytesReceivedTopic returns the topic the broker publishes
// its cumulative on-wire ingress-byte counter on.
func SysBytesReceivedTopic() string { return sysBytesReceivedTopic }

// SysBytesSentTopic returns the topic the broker publishes its
// cumulative on-wire egress-byte counter on.
func SysBytesSentTopic() string { return sysBytesSentTopic }

// BrokerVersionString is the value emitted at $SYS/broker/version.
// Exported so deployment-level code can override at link time if
// needed; defaults to "holocron" so a basic smoke test does not
// need to track release numbers.
var BrokerVersionString = "holocron"

// varintSize returns the number of bytes the MQTT Variable Byte
// Integer encoding uses for n per Section 1.5.5. Used by the
// $SYS/broker/bytes/received counter to compute a frame's on-wire
// size as `1 + varintSize(len(Body)) + len(Body)`.
func varintSize(n int) int {
	switch {
	case n < 128:
		return 1
	case n < 16384:
		return 2
	case n < 2097152:
		return 3
	default:
		return 4
	}
}

func (c *connState) send(b []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	n, err := c.conn.Write(b)
	// Observability (slice 44): count bytes actually written, so
	// a short write on error shows up as "n bytes went out"
	// rather than "the whole frame counted." Nil-safe for direct-
	// wired listeners (no router, no stats loop).
	if n > 0 && c.bytesSentCounter != nil {
		c.bytesSentCounter.Add(int64(n))
	}
	return err
}

// pickOutboundAlias returns (alias, firstUse) for topic. firstUse is
// true when this is the first time the alias has been handed out on
// this conn — the caller must keep the topic name on the outbound
// PUBLISH so the client can register the mapping. On subsequent
// calls for the same topic, firstUse=false and the caller should
// send an empty topic name to save bandwidth (Section 3.3.2.3.4).
//
// Returns (0, false) when outbound aliasing is disabled (client
// declared TopicAliasMaximum=0) or the window is full.
func (c *connState) pickOutboundAlias(topic string) (uint16, bool) {
	if c.clientTopicAliasMax == 0 {
		return 0, false
	}
	c.outAliasMu.Lock()
	defer c.outAliasMu.Unlock()
	if a, ok := c.outboundAliases[topic]; ok {
		return a, false
	}
	if c.nextOutAlias >= c.clientTopicAliasMax {
		// Window full. A later slice could implement LRU eviction;
		// for now, publish the full topic without an alias.
		return 0, false
	}
	c.nextOutAlias++
	alias := c.nextOutAlias
	c.outboundAliases[topic] = alias
	return alias, true
}

// recordInflight registers a QoS-1 delivery awaiting PUBACK. The
// full pendingDelivery is stored (not just the id) so a disconnect
// mid-flight can persist the body into the session attachment for
// redelivery (slice 5).
func (c *connState) recordInflight(id uint16, d pendingDelivery) {
	c.inflightMu.Lock()
	defer c.inflightMu.Unlock()
	c.outboundInflight[id] = d
}

// allocPacketID hands out the next MQTT packet identifier for
// QoS-1 server-to-client PUBLISH. Values are 1..65535 (zero is
// reserved per Section 2.2.1). Wraps around when the inflight set
// is small enough; if a conflict is detected (the allocator looped
// back onto a still-inflight id), returns 0 to signal "no id
// available" — the caller must drop the delivery.
func (c *connState) allocPacketID() uint16 {
	c.inflightMu.Lock()
	defer c.inflightMu.Unlock()
	// Try up to 65535 steps so a conn with an exhausted window
	// terminates the search rather than looping forever.
	for i := 0; i < 0xFFFF; i++ {
		c.nextPktID++
		if c.nextPktID == 0 {
			c.nextPktID = 1
		}
		if _, used := c.outboundInflight[c.nextPktID]; !used {
			return c.nextPktID
		}
	}
	return 0
}

func (c *connState) ackInflight(id uint16) {
	c.inflightMu.Lock()
	defer c.inflightMu.Unlock()
	delete(c.outboundInflight, id)
}

// snapshotInflight returns a shallow copy of the inflight map plus
// the next-id cursor. Called by teardownConn when persisting into
// the session attachment.
func (c *connState) snapshotInflight() (map[uint16]pendingDelivery, uint16) {
	c.inflightMu.Lock()
	defer c.inflightMu.Unlock()
	out := make(map[uint16]pendingDelivery, len(c.outboundInflight))
	for k, v := range c.outboundInflight {
		out[k] = v
	}
	return out, c.nextPktID
}

// handleConn is the per-connection state machine. CONNECT → CONNACK
// on first frame; subsequent PUBLISH / SUBSCRIBE / UNSUBSCRIBE /
// PINGREQ / DISCONNECT frames route through the handlers below.
// Any unimplemented packet type closes the conn so the client sees
// a protocol failure rather than a silent drop.
func (l *Listener) handleConn(conn net.Conn) {
	defer l.wg.Done()
	defer func() {
		l.mu.Lock()
		delete(l.conns, conn)
		l.mu.Unlock()
		_ = conn.Close()
	}()

	r := bufio.NewReader(conn)
	hs, ok := l.doHandshake(conn, r)
	if !ok {
		return
	}
	state := &connState{
		conn:                conn,
		bytesSentCounter:    &l.bytesSent,
		subs:                make(map[string]*pubsub.Subscription),
		subQoS:              make(map[string]uint8),
		outboundInflight:    make(map[uint16]pendingDelivery),
		qos2Received:        make(map[uint16]struct{}),
		topicAliases:        make(map[uint16]string),
		outboundAliases:     make(map[string]uint16),
		clientTopicAliasMax: hs.clientTopicAliasMax,
		clientID:            hs.clientID,
		cleanStart:          hs.cleanStart,
		willTopic:           hs.willTopic,
		willPayload:         hs.willPayload,
		willRetain:          hs.willRetain,
		willDelayInterval:   hs.willDelayInterval,
	}
	// Register ourselves as the current owner of the ClientID so a
	// later CONNECT with the same id can kick us (Section
	// 4.13.2.1). teardownConn closes the done channel so the
	// kicker can continue.
	owner := l.registerOwner(hs.clientID, conn)
	defer l.releaseOwner(hs.clientID, owner)
	// Observability (slice 36 + 38 + 39): bump the connected-count
	// gauge, the monotonic total-connects counter, and the
	// peak-concurrent high-watermark. Connected count decrements
	// in teardownConn; total-connects and maxConnected never do.
	current := l.connectedCount.Add(1)
	l.totalConnects.Add(1)
	l.raiseMaxConnected(current)
	l.publishConnectedCount()
	l.publishTotalConnects()
	l.publishMaxConnected()
	defer func() {
		l.connectedCount.Add(-1)
		l.publishConnectedCount()
	}()
	// Non-CleanStart reconnect that resumed a prior attachment:
	// redeliver every stashed inflight message with DUP=1 so the
	// subscriber side of the QoS-1 correlation still matches.
	// Section 3.3.2.3.3: drop entries past their Message Expiry
	// Interval instead of replaying them.
	if hs.priorAttachment != nil {
		now := time.Now()
		live := make(map[uint16]pendingDelivery, len(hs.priorAttachment.Inflight))
		for id, d := range hs.priorAttachment.Inflight {
			if !d.ExpiresAt.IsZero() && d.ExpiresAt.Before(now) {
				continue
			}
			live[id] = d
		}
		state.inflightMu.Lock()
		state.nextPktID = hs.priorAttachment.NextPacketID
		for id, d := range live {
			state.outboundInflight[id] = d
		}
		state.inflightMu.Unlock()
		for id, d := range live {
			frame := EncodePublish(Publish{
				TopicName:             d.Topic,
				Payload:               d.Payload,
				QoS:                   d.QoS,
				PacketIdentifier:      id,
				DUP:                   true,
				MessageExpiryInterval: remainingExpiry(d.ExpiresAt),
			})
			if err := state.send(frame); err != nil {
				return
			}
			// Observability (slice 41): count redelivered PUBLISHes
			// toward messages/sent so operators see DUP traffic.
			l.messagesSent.Add(1)
		}
	}
	// Ensure every router subscription owned by this conn is
	// unregistered on exit, and the session is Released so the
	// expiry timer arms against the real last-seen instant.
	defer l.teardownConn(state)

	// Arm the keep-alive read deadline per Section 3.1.2.10: the
	// server MUST disconnect a client that has not sent any frame
	// within 1.5× the declared KeepAlive. KeepAlive=0 disables.
	keepAliveTimeout := time.Duration(0)
	if hs.keepAlive > 0 {
		keepAliveTimeout = (time.Duration(hs.keepAlive) * time.Second * 3) / 2
	}
	for {
		if l.ctx.Err() != nil {
			return
		}
		if keepAliveTimeout > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(keepAliveTimeout))
		}
		f, err := ReadFrameMax(r, serverMaxPacketSize)
		if err != nil {
			// Max-packet-size violation gets a diagnostic
			// DISCONNECT so the client sees why the socket
			// dropped (Section 3.14.2.1 Reason 0x95). Every
			// other read error (EOF, truncation, timeout)
			// leaves the socket to its deferred Close.
			if errors.Is(err, ErrPacketTooLarge) {
				_ = state.send(EncodeDisconnect(ReasonCode(0x95), err.Error()))
			}
			return
		}
		// Observability (slice 44): count ingress bytes for
		// $SYS/broker/bytes/received. Fixed header is 1 byte +
		// the varint-encoded remaining length (varintSize); Body
		// carries the remaining-length bytes exactly.
		l.bytesReceived.Add(int64(1 + varintSize(len(f.Body)) + len(f.Body)))
		switch f.Type {
		case PacketDisconnect:
			// Section 3.14.4: a clean DISCONNECT suppresses the
			// Will, EXCEPT when the client sends reason code
			// 0x04 "Disconnect With Will Message" (Section
			// 3.14.2.2.2), in which case the Will MUST be
			// published. Slice 16 honors both.
			dc, err := DecodeDisconnect(f.Body)
			if err == nil && dc.ReasonCode == ReasonCode(0x04) {
				// Leave clearedWill=false so teardownConn fires the Will.
			} else {
				state.willMu.Lock()
				state.clearedWill = true
				state.willMu.Unlock()
			}
			// Section 3.14.2.2.2.3: the client may override its
			// session expiry at disconnect time. Re-Acquire the
			// session with the new interval so the deferred
			// teardownConn → Release stamps ExpiresAt from the
			// new value.
			if err == nil && dc.SessionExpiryInterval != nil {
				newExpiry := time.Duration(*dc.SessionExpiryInterval) * time.Second
				_, _ = l.sessions.Acquire(state.clientID, newExpiry)
			}
			return
		case PacketPingreq:
			if err := state.send([]byte{byte(PacketPingresp) << 4, 0x00}); err != nil {
				return
			}
		case PacketPublish:
			// Observability (slice 40): count ingress PUBLISH frames
			// before decode. mosquitto's $SYS/broker/messages/received
			// measures "PUBLISH arrived" rate, independent of whether
			// the frame validates.
			l.messagesReceived.Add(1)
			if err := l.handlePublish(state, f.Flags, f.Body); err != nil {
				_ = state.send(EncodeDisconnect(reasonOf(err), err.Error()))
				return
			}
		case PacketSubscribe:
			if err := l.handleSubscribe(state, f.Flags, f.Body); err != nil {
				_ = state.send(EncodeDisconnect(reasonOf(err), err.Error()))
				return
			}
		case PacketUnsubscribe:
			if err := l.handleUnsubscribe(state, f.Flags, f.Body); err != nil {
				_ = state.send(EncodeDisconnect(reasonOf(err), err.Error()))
				return
			}
		case PacketPuback:
			if err := l.handlePuback(state, f.Body); err != nil {
				_ = state.send(EncodeDisconnect(reasonOf(err), err.Error()))
				return
			}
		case PacketPubrel:
			// Fixed-header flags for PUBREL must be 0x02 per
			// Section 3.6.1 — any other value is Malformed.
			if f.Flags != 0x02 {
				_ = state.send(EncodeDisconnect(ReasonMalformedPacket, "pubrel reserved flags"))
				return
			}
			if err := l.handlePubrel(state, f.Body); err != nil {
				_ = state.send(EncodeDisconnect(reasonOf(err), err.Error()))
				return
			}
		default:
			return
		}
	}
}

// teardownConn releases every router subscription owned by the conn
// plus the session entry. Called from handleConn's exit defer so
// both the happy path (DISCONNECT) and the error path (socket drop)
// run the same cleanup.
//
// Slice 5: when the conn ran with CleanStart=false and had QoS-1
// deliveries awaiting PUBACK, stash those into the session
// Attachment so the next CONNECT with the same ClientID resumes
// them with DUP=1. CleanStart=true wipes the attachment so a
// client opting into fresh-session semantics does not rediscover
// old inflight state.
func (l *Listener) teardownConn(state *connState) {
	state.subsMu.Lock()
	subs := make([]*pubsub.Subscription, 0, len(state.subs))
	for _, s := range state.subs {
		subs = append(subs, s)
	}
	state.subs = nil
	state.subsMu.Unlock()
	if l.router != nil {
		for _, s := range subs {
			_ = l.router.Unsubscribe(s)
		}
	}
	// Observability (slice 42): drop every record this conn held
	// in one atomic decrement. The router Unsubscribe above
	// already deregistered the fan-out handler; this just keeps
	// $SYS/broker/subscriptions/count accurate.
	if n := int64(len(subs)); n > 0 {
		l.subscriptionCount.Add(-n)
		l.publishSubscriptionCount()
	}
	inflight, next := state.snapshotInflight()
	var attach *mqttSessionAttachment
	if !state.cleanStart && len(inflight) > 0 {
		attach = &mqttSessionAttachment{Inflight: inflight, NextPacketID: next}
	}
	// Ignore errors: the session may have been swept already, in
	// which case the attachment is moot.
	_ = l.sessions.SetAttachment(state.clientID, attach)
	_ = l.sessions.Release(state.clientID)

	// Will delivery (slice 10, delayed in slice 25). Publish when
	// the conn dropped without a clean DISCONNECT. If
	// WillDelayInterval > 0, schedule the publish via a timer the
	// next CONNECT with this ClientID can cancel (Section
	// 3.1.3.2.2). Immediate otherwise.
	state.willMu.Lock()
	cleared := state.clearedWill
	topic := state.willTopic
	payload := state.willPayload
	retain := state.willRetain
	delay := state.willDelayInterval
	state.willMu.Unlock()
	if cleared || topic == "" || l.router == nil {
		return
	}
	publish := func() {
		if retain {
			_, _ = l.router.PublishRetained(topic, payload)
		} else {
			_, _ = l.router.Publish(topic, payload)
		}
	}
	if delay == 0 {
		publish()
		return
	}
	// Arm a timer; the next CONNECT with this ClientID calls
	// cancelPendingWill which stops it.
	l.pendingWillsMu.Lock()
	// Pre-cancel any older pending Will under the same id
	// (defensive; the kick path should have cleared it).
	if prior, ok := l.pendingWills[state.clientID]; ok {
		prior.Stop()
	}
	clientID := state.clientID
	timer := time.AfterFunc(time.Duration(delay)*time.Second, func() {
		publish()
		l.pendingWillsMu.Lock()
		delete(l.pendingWills, clientID)
		l.pendingWillsMu.Unlock()
	})
	l.pendingWills[clientID] = timer
	l.pendingWillsMu.Unlock()
}

// cancelPendingWill stops any Will-delay timer for clientID so a
// reconnecting client does not trigger its own ghost Will after
// returning inside the delay window (Section 3.1.3.2.2).
func (l *Listener) cancelPendingWill(clientID string) {
	l.pendingWillsMu.Lock()
	t, ok := l.pendingWills[clientID]
	if ok {
		delete(l.pendingWills, clientID)
	}
	l.pendingWillsMu.Unlock()
	if ok {
		t.Stop()
	}
}

// handlePublish fans one MQTT PUBLISH out through the pub/sub
// router. QoS 0 is fire-and-forget; QoS 1 fans out then responds
// with PUBACK (Section 4.3.2); QoS 2 performs the full 4-way
// handshake with the client (PUBLISH → PUBREC → PUBREL → PUBCOMP,
// Section 4.3.3) but fans out exactly once and treats subscribers
// as at-least-once (ADR-0002: QoS 2 accepted on wire, downgraded
// internally).
func (l *Listener) handlePublish(state *connState, flags byte, body []byte) error {
	if l.router == nil {
		return errors.New("mqtt: pub/sub router not configured")
	}
	pub, err := DecodePublish(flags, body)
	if err != nil {
		return err
	}
	if pub.QoS > 2 {
		return newProtoError(ReasonQoSNotSupported, "mqtt: invalid QoS %d", pub.QoS)
	}
	// Topic Alias resolution (Section 3.3.2.3.4). The client either
	//   (a) registers a new alias → topic (TopicAlias + TopicName both set),
	//   (b) re-uses an alias (TopicAlias set, TopicName empty), or
	//   (c) omits TopicAlias entirely.
	// A zero alias is reserved; an alias above the server's cap
	// (serverTopicAliasMax, advertised in CONNACK) is a protocol error.
	if pub.TopicAlias != nil {
		alias := *pub.TopicAlias
		if alias == 0 || alias > serverTopicAliasMax {
			return newProtoError(ReasonProtocolError, "mqtt: topic alias %d out of range", alias)
		}
		state.topicAliasMu.Lock()
		if pub.TopicName == "" {
			topic, ok := state.topicAliases[alias]
			if !ok {
				state.topicAliasMu.Unlock()
				return newProtoError(ReasonProtocolError, "mqtt: topic alias %d not registered", alias)
			}
			pub.TopicName = topic
		} else {
			state.topicAliases[alias] = pub.TopicName
		}
		state.topicAliasMu.Unlock()
	}
	// QoS 2 dedup: a retransmission of the same packet-id (DUP=1 or
	// not) MUST NOT be re-published to subscribers (Section 4.4 +
	// ADR-0002). If the id is already in the pending set, skip the
	// publish but still ack with a fresh PUBREC so the client sees
	// the handshake advance.
	if pub.QoS == 2 {
		state.qos2ReceivedMu.Lock()
		_, dup := state.qos2Received[pub.PacketIdentifier]
		// Receive Maximum (Section 3.3.4): a non-duplicate PUBLISH
		// that would push the inflight set past the cap we
		// advertised is a protocol error. A duplicate (retry of
		// an id already in the set) does NOT count toward the
		// cap — that's exactly what the dedup branch is for.
		if !dup && len(state.qos2Received) >= int(serverReceiveMax) {
			state.qos2ReceivedMu.Unlock()
			return newProtoError(ReasonReceiveMaximumExceeded, "mqtt: receive maximum exceeded (%d)", serverReceiveMax)
		}
		if !dup {
			state.qos2Received[pub.PacketIdentifier] = struct{}{}
		}
		state.qos2ReceivedMu.Unlock()
		if !dup {
			_, err = l.router.PublishWithMeta(pub.TopicName, pub.Payload, pubsub.PublishMeta{
				Origin:                 state.clientID,
				Retained:               pub.Retain,
				ExpiresAt:              publishExpiresAt(pub),
				PayloadFormatIndicator: pub.PayloadFormatIndicator,
				ContentType:            pub.ContentType,
				ResponseTopic:          pub.ResponseTopic,
				CorrelationData:        pub.CorrelationData,
				CorrelationSet:         pub.correlationSet,
				UserProperties:         toRouterUserProps(pub.UserProperties),
			})
			if err != nil {
				return err
			}
		}
		return state.send(EncodePubrec(pub.PacketIdentifier, ReasonSuccess))
	}
	_, err = l.router.PublishWithMeta(pub.TopicName, pub.Payload, pubsub.PublishMeta{
		Origin:                 state.clientID,
		Retained:               pub.Retain,
		ExpiresAt:              publishExpiresAt(pub),
		PayloadFormatIndicator: pub.PayloadFormatIndicator,
		ContentType:            pub.ContentType,
		ResponseTopic:          pub.ResponseTopic,
		CorrelationData:        pub.CorrelationData,
		CorrelationSet:         pub.correlationSet,
		UserProperties:         toRouterUserProps(pub.UserProperties),
	})
	if err != nil {
		return err
	}
	if pub.QoS == 1 {
		return state.send(EncodePuback(Puback{PacketIdentifier: pub.PacketIdentifier}))
	}
	return nil
}

// toRouterUserProps copies MQTT UserProperty pairs into the
// pubsub.PublishUserProp shape — same fields, different package.
// Returns nil for an empty input so PublishMeta's zero value stays
// cheap when no properties are present.
func toRouterUserProps(in []UserProperty) []pubsub.PublishUserProp {
	if len(in) == 0 {
		return nil
	}
	out := make([]pubsub.PublishUserProp, len(in))
	for i, p := range in {
		out[i] = pubsub.PublishUserProp{Key: p.Key, Value: p.Value}
	}
	return out
}

// fromRouterUserProps is the inverse; used by the subscribe-side
// handler to echo the publisher's User Properties onto each
// outbound PUBLISH.
func fromRouterUserProps(in []pubsub.PublishUserProp) []UserProperty {
	if len(in) == 0 {
		return nil
	}
	out := make([]UserProperty, len(in))
	for i, p := range in {
		out[i] = UserProperty{Key: p.Key, Value: p.Value}
	}
	return out
}

// remainingExpiry converts a ExpiresAt instant to the Message
// Expiry Interval value to emit on outbound PUBLISH (Section
// 3.3.2.3.3 §4: subtract elapsed time from the interval before
// sending). Returns nil for a zero-time deadline (no expiry) or
// a deadline already in the past (dropped by the caller before
// delivery). Rounds up to the next whole second so a short window
// does not collapse to zero (which the spec treats as "no expiry").
func remainingExpiry(deadline time.Time) *uint32 {
	if deadline.IsZero() {
		return nil
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return nil
	}
	secs := uint32((remaining + time.Second - 1) / time.Second)
	if secs == 0 {
		secs = 1
	}
	return &secs
}

// publishExpiresAt converts a PUBLISH's Message Expiry Interval
// property (Section 3.3.2.3.3) to a wall-clock instant. Zero-value
// time means "no expiry": nil property OR property value 0 both
// map there per the spec.
func publishExpiresAt(p Publish) time.Time {
	if p.MessageExpiryInterval == nil || *p.MessageExpiryInterval == 0 {
		return time.Time{}
	}
	return time.Now().Add(time.Duration(*p.MessageExpiryInterval) * time.Second)
}

// handlePubrel closes the QoS-2 handshake for one packet identifier.
// Section 3.6: the server clears its "received PUBLISH" state and
// replies with PUBCOMP. A PUBREL for an unknown id still gets a
// PUBCOMP, but with ReasonPacketIdentifierNotFound (0x92) per
// Section 3.6.2.1.
func (l *Listener) handlePubrel(state *connState, body []byte) error {
	rel, err := DecodePubrel(body)
	if err != nil {
		return err
	}
	state.qos2ReceivedMu.Lock()
	_, known := state.qos2Received[rel.PacketIdentifier]
	if known {
		delete(state.qos2Received, rel.PacketIdentifier)
	}
	state.qos2ReceivedMu.Unlock()
	reason := ReasonSuccess
	if !known {
		reason = ReasonPacketIdentifierNotFound
	}
	return state.send(EncodePubcomp(rel.PacketIdentifier, reason))
}

// handlePuback clears the inflight entry for a packet identifier
// the server delivered to this subscriber at QoS 1. Slice 4 does
// not persist the inflight map; a missing packet id is tolerated
// (idempotent ack) so a client retrying PUBACKs does not get
// disconnected.
func (l *Listener) handlePuback(state *connState, body []byte) error {
	puback, err := DecodePuback(body)
	if err != nil {
		return err
	}
	state.ackInflight(puback.PacketIdentifier)
	return nil
}

// handleSubscribe registers each requested filter with the router
// and replies with SUBACK. The registered handler encodes every
// matching message as a PUBLISH frame and writes it back to this
// conn (QoS 0 — no PUBACK, no retained-message replay-to-connection
// yet beyond the router's existing retained-at-subscribe behavior).
func (l *Listener) handleSubscribe(state *connState, flags byte, body []byte) error {
	// Section 3.8.1: reserved flags nibble must be 0x02.
	if flags != 0x02 {
		return fmt.Errorf("%w: subscribe reserved flags 0x%02x", ErrMalformedPacket, flags)
	}
	if l.router == nil {
		return errors.New("mqtt: pub/sub router not configured")
	}
	sub, err := DecodeSubscribe(body)
	if err != nil {
		return err
	}
	reasons := make([]ReasonCode, 0, len(sub.Filters))
	for _, f := range sub.Filters {
		filter := f.Filter
		// Broker caps the granted QoS at 1 (MaximumQoS in CONNACK).
		// A subscribe that asks for QoS 2 is served at QoS 1 —
		// MQTT 5.0 §3.9.3 allows "any QoS less than or equal to
		// the requested QoS" as a legal grant.
		grantedQoS := f.QoS
		if grantedQoS > 1 {
			grantedQoS = 1
		}
		// The handler closure captures state + grantedQoS so a
		// late PUBLISH finds the live conn's write mutex + socket
		// and picks the right delivery shape.
		// Section 3.8.2.1.2: a SUBSCRIBE's Subscription Identifier
		// (if present) MUST be echoed on every PUBLISH this
		// subscription causes. Capture it once; the closure
		// below stamps each delivery.
		var subID *uint32
		if sub.SubscriptionIdentifier != nil {
			v := *sub.SubscriptionIdentifier
			subID = &v
		}
		// Capture subscription-options bits the handler needs at
		// delivery time (NoLocal + RetainAsPublished). Freezing
		// them into locals avoids re-reading the per-conn sub map
		// on every delivery.
		noLocal := f.NoLocal
		retainAsPub := f.RetainAsPublished
		handler := func(topic string, payload []byte, meta pubsub.PublishMeta) {
			// NoLocal (Section 3.8.3.1 bit 2): suppress the
			// delivery when the publisher's Origin matches the
			// subscribing conn's identity.
			if noLocal && meta.Origin != nil {
				if cid, ok := meta.Origin.(string); ok && cid == state.clientID {
					return
				}
			}
			p := Publish{
				TopicName:              topic,
				Payload:                payload,
				QoS:                    grantedQoS,
				SubscriptionIdentifier: subID,
				// User-visible publish properties pass through
				// unchanged (Sections 3.3.2.3.2–6). Together they
				// support UTF-8 hints + request/response.
				PayloadFormatIndicator: meta.PayloadFormatIndicator,
				ContentType:            meta.ContentType,
				ResponseTopic:          meta.ResponseTopic,
				CorrelationData:        meta.CorrelationData,
				correlationSet:         meta.CorrelationSet,
				UserProperties:         fromRouterUserProps(meta.UserProperties),
				// Section 3.3.2.3.3 §4: the delivered Message
				// Expiry Interval is the remaining window, not
				// the publisher's original value.
				MessageExpiryInterval: remainingExpiry(meta.ExpiresAt),
			}
			// Section 3.3.1.3: retained-replay deliveries MUST set
			// Retain=1 regardless of RetainAsPublished, so the
			// subscriber can tell a historical retained message
			// from a live PUBLISH. For live fan-out, bit 3
			// RetainAsPublished governs: when set, preserve the
			// publisher's Retain flag; when clear, rewrite to 0.
			if meta.ReplayAtSubscribe {
				p.Retain = true
			} else if retainAsPub {
				p.Retain = meta.Retained
			}
			if grantedQoS == 1 {
				id := state.allocPacketID()
				if id == 0 {
					// Packet-id window exhausted — drop. A
					// later slice adds backpressure + a
					// bounded pending queue.
					return
				}
				p.PacketIdentifier = id
				// Record BEFORE the write so a disconnect
				// between the two sees the entry and
				// teardownConn stashes it. The payload is
				// copied because the router owns the slice
				// handed to the handler only for the duration
				// of the call.
				state.recordInflight(id, pendingDelivery{
					Topic:     topic,
					Payload:   append([]byte(nil), payload...),
					QoS:       grantedQoS,
					PacketID:  id,
					ExpiresAt: meta.ExpiresAt,
				})
			}
			// Outbound Topic Alias (slice 15). First use sends
			// the full topic + alias; subsequent uses send
			// empty topic + alias so the client resolves from
			// its stored mapping (Section 3.3.2.3.4).
			if alias, firstUse := state.pickOutboundAlias(topic); alias != 0 {
				p.TopicAlias = &alias
				if !firstUse {
					p.TopicName = ""
				}
			}
			_ = state.send(EncodePublish(p))
			// Observability (slice 41): one PUBLISH frame
			// written toward this subscriber. Retained
			// replays and normal fan-out both land here.
			l.messagesSent.Add(1)
		}
		// Section 3.8.3.1 RetainHandling:
		//   0 — always replay retained messages at subscribe time
		//   1 — replay only if the subscription does not currently
		//       exist for this conn (i.e. a fresh filter, not a
		//       re-subscribe)
		//   2 — never replay at subscribe time
		// Capture "existed" under the subs mutex before registering.
		state.subsMu.Lock()
		_, existed := state.subs[filter]
		state.subsMu.Unlock()
		replayRetained := true
		switch f.RetainHandling {
		case 2:
			replayRetained = false
		case 1:
			replayRetained = !existed
		}
		rsub, err := l.router.SubscribeOpt(filter, handler, replayRetained)
		if err != nil {
			reasons = append(reasons, ReasonTopicFilterInvalid)
			continue
		}
		state.subsMu.Lock()
		// If the client re-subscribes to the same filter, replace
		// the prior entry and unregister the old handler so one
		// message does not fan out to two writers.
		prior, replacing := state.subs[filter]
		if replacing {
			_ = l.router.Unsubscribe(prior)
		}
		state.subs[filter] = rsub
		state.subQoS[filter] = grantedQoS
		state.subsMu.Unlock()
		// Observability (slice 42): count the sub only when the
		// filter is new to this conn — a replace is net zero.
		// Publishing on the transition keeps the retained value
		// accurate between 10 s sysStatsLoop ticks.
		if !replacing {
			l.subscriptionCount.Add(1)
			l.publishSubscriptionCount()
		}
		// The reason code the client receives mirrors the granted
		// QoS: 0x00 for QoS 0, 0x01 for QoS 1 (Section 3.9.3).
		reasons = append(reasons, ReasonCode(grantedQoS))
	}
	return state.send(EncodeSuback(sub.PacketIdentifier, reasons))
}

// handleUnsubscribe tears down the router registration for each
// filter and replies with UNSUBACK.
func (l *Listener) handleUnsubscribe(state *connState, flags byte, body []byte) error {
	if flags != 0x02 {
		return fmt.Errorf("%w: unsubscribe reserved flags 0x%02x", ErrMalformedPacket, flags)
	}
	if l.router == nil {
		return errors.New("mqtt: pub/sub router not configured")
	}
	unsub, err := DecodeUnsubscribe(body)
	if err != nil {
		return err
	}
	reasons := make([]ReasonCode, 0, len(unsub.Filters))
	for _, filter := range unsub.Filters {
		state.subsMu.Lock()
		prior, ok := state.subs[filter]
		if ok {
			delete(state.subs, filter)
			delete(state.subQoS, filter)
		}
		state.subsMu.Unlock()
		if !ok {
			reasons = append(reasons, 0x11) // No subscription existed
			continue
		}
		if err := l.router.Unsubscribe(prior); err != nil {
			reasons = append(reasons, ReasonUnspecifiedError)
			continue
		}
		// Observability (slice 42): one fewer active subscription.
		l.subscriptionCount.Add(-1)
		l.publishSubscriptionCount()
		reasons = append(reasons, ReasonSuccess)
	}
	return state.send(EncodeUnsuback(unsub.PacketIdentifier, reasons))
}

// handshakeResult carries everything handleConn needs to seed the
// per-conn state after a successful CONNECT: the registered client
// id, the CleanStart flag (teardownConn consults it to decide
// whether to persist inflight), and any prior session attachment
// that the new conn should resume.
type handshakeResult struct {
	clientID          string
	cleanStart        bool
	priorAttachment   *mqttSessionAttachment
	willTopic         string
	willPayload       []byte
	willRetain        bool
	willDelayInterval uint32
	// keepAlive is the client-declared keep-alive in seconds
	// (Section 3.1.2.10). Zero disables the server's read-deadline
	// enforcement; non-zero arms a deadline of 1.5× this value
	// before each ReadFrame (Section 3.1.2.10: server MUST
	// disconnect if no frame arrives within 1.5× the keep-alive).
	keepAlive uint16
	// clientTopicAliasMax is the peer's declared Topic Alias
	// Maximum (Section 3.1.2.11.5). Zero disables outbound
	// alias use; non-zero lets the server issue up to that many
	// aliases on server-to-client PUBLISH frames.
	clientTopicAliasMax uint16
}

// doHandshake reads the first frame on a new conn, expects it to be
// CONNECT, validates the protocol + client-id, and sends the
// matching CONNACK. Returns a populated handshakeResult on success
// and ok=false (with the conn still open) on any failure — the
// deferred Close in the caller drops the socket.
func (l *Listener) doHandshake(conn net.Conn, r *bufio.Reader) (handshakeResult, bool) {
	// The spec allows an idle keep-alive-free connect; a short
	// read deadline here keeps resource usage bounded if a
	// scanner / port-scanner opens the port without ever sending.
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	f, err := ReadFrameMax(r, serverMaxPacketSize)
	_ = conn.SetReadDeadline(time.Time{})
	if err != nil {
		return handshakeResult{}, false
	}
	// Observability (slice 44): count the CONNECT frame's on-wire
	// size against bytes/received. Fixed header is 1 byte plus the
	// varint-encoded remaining length; Body holds the remainder.
	l.bytesReceived.Add(int64(1 + varintSize(len(f.Body)) + len(f.Body)))
	if f.Type != PacketConnect {
		return handshakeResult{}, false
	}

	connect, err := DecodeConnect(f.Body)
	if err != nil {
		return handshakeResult{}, false
	}

	if connect.ProtocolName != "MQTT" || connect.ProtocolVersion != ProtocolVersion50 {
		writeConnackFailure(conn, ReasonUnsupportedProtocolVersion, "server requires MQTT 5.0")
		return handshakeResult{}, false
	}

	// Section 3.1.2.11.9 Authentication Data MUST NOT appear without
	// Authentication Method — malformed enhanced-auth CONNECTs get a
	// ProtocolError CONNACK (0x82) rather than silent admission.
	if connect.AuthenticationMethod == nil && len(connect.AuthenticationData) > 0 {
		writeConnackFailure(conn, ReasonProtocolError, "Authentication Data without Authentication Method")
		return handshakeResult{}, false
	}
	// Section 4.12.1 enhanced authentication: when the client
	// advertises an Authentication Method, the server MUST either
	// negotiate that method or reject with BadAuthenticationMethod
	// (0x8C). This broker does not yet implement any enhanced-auth
	// method, so a client advertising one is rejected cleanly here
	// instead of silently falling back to UserName/Password auth.
	// The native-wire path (JWT/mTLS) + MQTT UserName/Password
	// (slice 33) stay available to any client that leaves this
	// property unset.
	if connect.AuthenticationMethod != nil {
		method := *connect.AuthenticationMethod
		writeConnackFailure(conn, ReasonBadAuthenticationMethod, "enhanced authentication method "+method+" not supported")
		return handshakeResult{}, false
	}
	// Server-assigned ClientID (Section 3.1.3.1, slice 11): empty
	// ClientID is legal only when CleanStart=1 because there is no
	// session to resume. Rejecting empty+CleanStart=0 avoids
	// re-stapling the Server's assigned id to an unrelated prior
	// session on next connect.
	assignedClientID := ""
	if connect.ClientID == "" {
		if !connect.CleanStart {
			writeConnackFailure(conn, ReasonClientIdentifierNotValid, "empty ClientID requires CleanStart=1")
			return handshakeResult{}, false
		}
		assignedClientID = l.generateAssignedClientID()
		connect.ClientID = assignedClientID
	}

	// UserName/Password validation (Section 3.1.3.5–6, slice 33).
	// A configured AuthFunc may reject the connection with a
	// specific reason code before any session state is touched.
	if l.authFn != nil {
		ok, reason := l.authFn(connect.ClientID, connect.UserName, connect.Password)
		if !ok {
			if reason == 0 {
				reason = ReasonBadUserNameOrPassword
			}
			writeConnackFailure(conn, reason, "authentication failed")
			return handshakeResult{}, false
		}
	}

	// Section 4.13.2.1: a second CONNECT with the same ClientID
	// takes over the prior session. Close the previous conn and
	// wait for its teardown so the session store slot is released
	// before we Acquire it ourselves. Slice-2 rejected this with
	// SessionTakenOver; the reject lives on for a different path
	// (two conns racing the same Acquire from the native-wire
	// tier where no takeover semantics are promised).
	l.kickExistingOwner(connect.ClientID)
	// Section 3.1.3.2.2: cancel any pending Will-delay timer for
	// this ClientID — the owner is back inside the window, so
	// the "they left" broadcast no longer applies.
	l.cancelPendingWill(connect.ClientID)
	priorSess, existed := l.sessions.Get(connect.ClientID)
	sessionExisted := existed == nil
	var attachment *mqttSessionAttachment
	if sessionExisted && !connect.CleanStart {
		// Retrieve any slice-5 attachment from the prior session so
		// handleConn can replay inflight PUBLISHes with DUP=1.
		if a, ok := priorSess.Attachment.(*mqttSessionAttachment); ok {
			attachment = a
		}
	}
	if connect.CleanStart && sessionExisted {
		// Spec: discard prior session + its attachment.
		_ = l.sessions.SetAttachment(connect.ClientID, nil)
		_ = l.sessions.Release(connect.ClientID)
		sessionExisted = false
	}

	expiry := l.defaultSessionExpiry
	if connect.SessionExpiryInterval != nil {
		expiry = time.Duration(*connect.SessionExpiryInterval) * time.Second
	}
	if _, err := l.sessions.Acquire(connect.ClientID, expiry); err != nil {
		writeConnackFailure(conn, ReasonUnspecifiedError, err.Error())
		return handshakeResult{}, false
	}

	maxQoS := uint8(1)
	retainAvail := uint8(1)
	topicAliasMax := uint16(serverTopicAliasMax)
	// Capability advertisements (Section 3.2.2.3). Wildcards +
	// Subscription Identifiers + Shared Subscriptions are all
	// implemented by this broker, so declare them so compliant
	// clients (Paho, mosquitto) can skip the capability probe.
	wildcardAvail := uint8(1)
	subIDAvail := uint8(1)
	sharedAvail := uint8(1)
	maxPacketSize := serverMaxPacketSize
	receiveMax := serverReceiveMax
	connack := Connack{
		SessionPresent:                  sessionExisted && !connect.CleanStart,
		ReasonCode:                      ReasonSuccess,
		MaximumQoS:                      &maxQoS,
		RetainAvailable:                 &retainAvail,
		TopicAliasMaximum:               &topicAliasMax,
		WildcardSubscriptionAvailable:   &wildcardAvail,
		SubscriptionIdentifierAvailable: &subIDAvail,
		SharedSubscriptionAvailable:     &sharedAvail,
		MaximumPacketSize:               &maxPacketSize,
		ReceiveMaximum:                  &receiveMax,
	}
	if assignedClientID != "" {
		// Section 3.1.3.1: a server-assigned ClientID is returned in
		// the Assigned Client Identifier property so the client can
		// address its own session on reconnect.
		connack.AssignedClientIdentifier = &assignedClientID
	}
	if _, err := conn.Write(EncodeConnack(connack)); err != nil {
		_ = l.sessions.Release(connect.ClientID)
		return handshakeResult{}, false
	}
	hsResult := handshakeResult{
		clientID:          connect.ClientID,
		cleanStart:        connect.CleanStart,
		priorAttachment:   attachment,
		willTopic:         connect.WillTopic,
		willPayload:       connect.WillPayload,
		willRetain:        connect.WillRetain,
		willDelayInterval: connect.WillDelayInterval,
		keepAlive:         connect.KeepAlive,
	}
	if connect.TopicAliasMaximum != nil {
		hsResult.clientTopicAliasMax = *connect.TopicAliasMaximum
	}
	return hsResult, true
}

// kickExistingOwner closes any conn currently owning clientID and
// waits for its handleConn goroutine to finish teardown. After this
// returns, the session.Store slot for clientID is either Released
// (owner finished cleanly) or about to be. Safe to call with no
// current owner — just a no-op.
func (l *Listener) kickExistingOwner(clientID string) {
	l.ownersMu.Lock()
	prior, ok := l.owners[clientID]
	// Do NOT remove the entry here — teardownConn's deferred
	// cleanup owns that step so the done channel's close is
	// serialised with the map delete.
	l.ownersMu.Unlock()
	if !ok {
		return
	}
	_ = prior.conn.Close()
	<-prior.done
}

// registerOwner places this conn in the owners map so a future
// CONNECT with the same ClientID can locate + kick it. Returns the
// connOwner the new owner should close on teardown.
func (l *Listener) registerOwner(clientID string, conn net.Conn) *connOwner {
	owner := &connOwner{conn: conn, done: make(chan struct{})}
	l.ownersMu.Lock()
	l.owners[clientID] = owner
	l.ownersMu.Unlock()
	return owner
}

// releaseOwner removes this conn's entry from the owners map +
// closes done so a kickExistingOwner waiter unblocks. Only removes
// when the entry is still ours — a concurrent takeover may have
// swapped in a replacement after kickExistingOwner closed our
// socket.
func (l *Listener) releaseOwner(clientID string, owner *connOwner) {
	l.ownersMu.Lock()
	if cur, ok := l.owners[clientID]; ok && cur == owner {
		delete(l.owners, clientID)
	}
	l.ownersMu.Unlock()
	close(owner.done)
}

// generateAssignedClientID returns a 32-char hex string drawn from
// crypto/rand. Prefixed with "auto-" so logs make the server-
// assigned ids distinguishable from client-chosen ones at a glance.
// Section 3.1.3.1 does not constrain the format beyond "unique
// and valid UTF-8"; the hex form is UTF-8-safe and stays short
// enough to fit in log columns.
func (l *Listener) generateAssignedClientID() string {
	b := make([]byte, 16)
	if _, err := cryptorand.Read(b); err != nil {
		// Rand failure is a terminal condition — surface via a
		// recognisable id so the operator spots it in logs.
		return fmt.Sprintf("auto-rand-fail-%d", time.Now().UnixNano())
	}
	return "auto-" + hex.EncodeToString(b)
}

// writeConnackFailure sends a CONNACK carrying reason + an optional
// human-readable ReasonString. Errors on the write are swallowed —
// the deferred conn.Close in the caller terminates the connection
// either way.
func writeConnackFailure(w io.Writer, reason ReasonCode, message string) {
	c := Connack{ReasonCode: reason}
	if message != "" {
		c.ReasonString = &message
	}
	_, _ = w.Write(EncodeConnack(c))
}
