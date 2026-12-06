package mqtt

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/session"
)

// Listener is the MQTT 5.0 TCP front door (M4 slice 2). It accepts
// connections, enforces the CONNECT → CONNACK handshake, and keeps
// each conn alive until DISCONNECT, EOF, or an unrecoverable
// protocol error. Slice 2 stops after the handshake: a client can
// connect, authenticate its Client ID, receive CONNACK, send
// DISCONNECT. Later slices extend the frame loop to handle
// PUBLISH/SUBSCRIBE/UNSUBSCRIBE/PINGREQ.
//
// One Listener per broker process. The TCP accept loop runs in its
// own goroutine; each accepted conn spawns one more goroutine that
// handles the state machine.
type Listener struct {
	sessions *session.Store

	mu        sync.Mutex
	listener  net.Listener
	conns     map[net.Conn]struct{}
	closing   bool
	ctx       context.Context
	cancelCtx context.CancelFunc
	wg        sync.WaitGroup

	// defaultSessionExpiry is the fallback used when a CONNECT
	// packet omits the Session Expiry Interval property — this is
	// the server-side knob that controls how long a QoS 1
	// subscriber's buffer survives disconnect. Mirrors the
	// pub/sub-layer default from M3 slice 3.
	defaultSessionExpiry time.Duration
}

// NewListener returns an unstarted Listener wired to sessions. Call
// Listen to bind an address and start the accept loop; call Close to
// stop accepting + shut down live conns.
func NewListener(sessions *session.Store) *Listener {
	ctx, cancel := context.WithCancel(context.Background())
	return &Listener{
		sessions:             sessions,
		conns:                make(map[net.Conn]struct{}),
		ctx:                  ctx,
		cancelCtx:            cancel,
		defaultSessionExpiry: time.Hour,
	}
}

// Listen binds to addr and begins accepting connections. Returns the
// actual listening net.Addr so tests can pick :0 and observe the
// allocated port. Safe to call once per Listener; subsequent calls
// error.
func (l *Listener) Listen(addr string) (net.Addr, error) {
	l.mu.Lock()
	if l.listener != nil {
		l.mu.Unlock()
		return nil, errors.New("mqtt: listener already started")
	}
	nl, err := net.Listen("tcp", addr)
	if err != nil {
		l.mu.Unlock()
		return nil, fmt.Errorf("mqtt: listen %s: %w", addr, err)
	}
	l.listener = nl
	l.mu.Unlock()

	l.wg.Add(1)
	go l.acceptLoop(nl)
	return nl.Addr(), nil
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
	l.mu.Unlock()
	l.cancelCtx()
	if nl != nil {
		_ = nl.Close()
	}
	for _, c := range conns {
		_ = c.Close()
	}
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

// handleConn is the per-connection state machine. Slice 2 covers
// CONNECT → CONNACK + loop reading further frames until DISCONNECT
// or EOF. Future slices extend the loop body as more frame types
// become handled.
func (l *Listener) handleConn(conn net.Conn) {
	defer l.wg.Done()
	defer func() {
		l.mu.Lock()
		delete(l.conns, conn)
		l.mu.Unlock()
		_ = conn.Close()
	}()

	r := bufio.NewReader(conn)
	clientID, ok := l.doHandshake(conn, r)
	if !ok {
		return
	}
	// The session Release is deferred until the frame loop exits so
	// the session's expiry timer arms against the actual last-seen
	// instant.
	defer func() {
		_ = l.sessions.Release(clientID)
	}()

	for {
		if l.ctx.Err() != nil {
			return
		}
		f, err := ReadFrame(r)
		if err != nil {
			// EOF is the clean-disconnect case. Any other error
			// is logged indirectly by closing the conn.
			return
		}
		switch f.Type {
		case PacketDisconnect:
			// Slice 2 does not parse the DISCONNECT body; the
			// mere arrival is enough to exit cleanly.
			return
		case PacketPingreq:
			// PINGRESP is a fixed-shape 2-byte packet — easy
			// win for slice 2 so clients that heartbeat
			// before issuing other ops stay alive.
			if _, err := conn.Write([]byte{byte(PacketPingresp) << 4, 0x00}); err != nil {
				return
			}
		default:
			// Any other packet type is not yet implemented.
			// Close the conn so the client sees a protocol
			// failure rather than a silent drop. Slice 3 adds
			// PUBLISH/SUBSCRIBE handling here.
			return
		}
	}
}

// doHandshake reads the first frame on a new conn, expects it to be
// CONNECT, validates the protocol + client-id, and sends the
// matching CONNACK. Returns the registered client id on success and
// false (with the conn still open) on any failure — the deferred
// Close will drop the socket.
func (l *Listener) doHandshake(conn net.Conn, r *bufio.Reader) (string, bool) {
	// The spec allows an idle keep-alive-free connect; a short
	// read deadline here keeps resource usage bounded if a
	// scanner / port-scanner opens the port without ever sending.
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	f, err := ReadFrame(r)
	_ = conn.SetReadDeadline(time.Time{})
	if err != nil {
		return "", false
	}
	if f.Type != PacketConnect {
		// Section 3.1 requires CONNECT as the first packet. Any
		// other type is a protocol violation; close silently.
		return "", false
	}

	connect, err := DecodeConnect(f.Body)
	if err != nil {
		return "", false
	}

	// Protocol validation — any non-5.0 CONNECT is rejected with
	// the appropriate reason code so compliant clients retry on
	// a supported version.
	if connect.ProtocolName != "MQTT" || connect.ProtocolVersion != ProtocolVersion50 {
		writeConnackFailure(conn, ReasonUnsupportedProtocolVersion, "server requires MQTT 5.0")
		return "", false
	}
	if connect.ClientID == "" {
		// Server-assigned client IDs are legal (Section 3.1.3.1)
		// but deferred — slice 2 requires the client to pick one.
		writeConnackFailure(conn, ReasonClientIdentifierNotValid, "client id required")
		return "", false
	}

	// SessionPresent is true if (a) the Client ID already had a
	// session AND (b) CleanStart is false (Section 3.2.2.1.1).
	// A second CONNECT against an already-attached session is a
	// takeover request — slice 2 does not yet support takeover and
	// returns SessionTakenOver so the client sees an unambiguous
	// signal.
	if l.sessions.IsAttached(connect.ClientID) {
		writeConnackFailure(conn, ReasonSessionTakenOver, "client id already attached")
		return "", false
	}
	_, existed := l.sessions.Get(connect.ClientID)
	sessionExisted := existed == nil
	if connect.CleanStart && sessionExisted {
		// Spec requires discarding the prior session. slice 5's
		// persisted session table makes this consequential —
		// here we just drop the entry so Acquire builds a fresh
		// one. Touch the attached flag via Acquire+Release
		// pattern.
		_ = l.sessions.Release(connect.ClientID)
		sessionExisted = false
	}

	expiry := l.defaultSessionExpiry
	if connect.SessionExpiryInterval != nil {
		expiry = time.Duration(*connect.SessionExpiryInterval) * time.Second
	}
	if _, err := l.sessions.Acquire(connect.ClientID, expiry); err != nil {
		writeConnackFailure(conn, ReasonUnspecifiedError, err.Error())
		return "", false
	}

	// CONNACK: MaximumQoS=1 declares to the client that QoS 2
	// publishes are not honored at full fidelity (ADR-0002); the
	// handler layer downgrades them in a later slice.
	maxQoS := uint8(1)
	retainAvail := uint8(1)
	connack := Connack{
		SessionPresent:  sessionExisted && !connect.CleanStart,
		ReasonCode:      ReasonSuccess,
		MaximumQoS:      &maxQoS,
		RetainAvailable: &retainAvail,
	}
	if _, err := conn.Write(EncodeConnack(connack)); err != nil {
		_ = l.sessions.Release(connect.ClientID)
		return "", false
	}
	return connect.ClientID, true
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
