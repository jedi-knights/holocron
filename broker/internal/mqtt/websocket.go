package mqtt

import (
	"bufio"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

// MQTT 5.0 over WebSocket per Section 6 + RFC 6455. The transport
// is a thin BiDi byte stream: each MQTT packet is carried as the
// payload of one or more WebSocket binary frames; the frame
// boundaries are not significant to MQTT, so Read coalesces
// payloads and ReadFrame in listener.go consumes them unchanged.
//
// The implementation is deliberately hand-rolled rather than
// pulling in gorilla/websocket or coder/websocket: the surface we
// need is binary-only, fragmentation-tolerant, with ping/pong and
// close — maybe 200 lines of RFC 6455. Trading 200 lines for a
// transitive-dep closure isn't a trade we want.

// RFC 6455 Section 1.3 — the GUID the server appends to the
// client's Sec-WebSocket-Key before hashing.
const wsAcceptGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// MQTT 5.0 Section 6.1: the subprotocol identifier the server must
// echo in Sec-WebSocket-Protocol so MQTT-aware clients recognise
// the upgrade.
const wsSubprotocolMQTT = "mqtt"

// RFC 6455 Section 5.2 opcodes.
const (
	wsOpcodeContinuation byte = 0x0
	wsOpcodeText         byte = 0x1
	wsOpcodeBinary       byte = 0x2
	wsOpcodeClose        byte = 0x8
	wsOpcodePing         byte = 0x9
	wsOpcodePong         byte = 0xA
)

// wsFrameSizeLimit caps a single inbound WebSocket frame's payload
// length. MQTT packets can be large; the listener's
// serverMaxPacketSize already enforces the MQTT-level ceiling, so
// at the WebSocket layer we mirror that bound to short-circuit DoS
// attempts that send a header claiming a multi-GiB payload.
const wsFrameSizeLimit = int64(serverMaxPacketSize) + 1024

// wsConn is a net.Conn adapter that reads and writes MQTT bytes
// over a WebSocket connection. Read drains client-masked binary
// frames (unmasking per RFC 6455 §5.3); Write sends one unmasked
// binary frame per call (RFC 6455 §5.1: server MUST NOT mask).
type wsConn struct {
	raw net.Conn
	br  *bufio.Reader

	readMu  sync.Mutex
	readBuf []byte // unread payload bytes from the last WS frame

	writeMu sync.Mutex
	closed  bool
}

// newWSConn wraps an upgraded conn so handleConn can operate on
// it exactly like a raw net.Conn. The caller must have completed
// the HTTP Upgrade handshake before calling this.
func newWSConn(raw net.Conn, br *bufio.Reader) *wsConn {
	return &wsConn{raw: raw, br: br}
}

// Read fills p with MQTT bytes drained from the next available
// WebSocket binary frame(s). Short reads are fine — MQTT's
// ReadFrame consumes byte-by-byte for the variable-length header,
// so we never need to coalesce whole MQTT packets at this layer.
func (c *wsConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	for len(c.readBuf) == 0 {
		payload, opcode, err := c.readFramePayload()
		if err != nil {
			return 0, err
		}
		switch opcode {
		case wsOpcodeBinary, wsOpcodeContinuation:
			c.readBuf = payload
		case wsOpcodePing:
			// Reflect pings as pongs to keep intermediaries happy.
			// Ignore write errors — a dead write breaks the next
			// Read anyway via the raw conn.
			_ = c.writeFrame(wsOpcodePong, payload)
		case wsOpcodePong:
			// Peer-initiated pong; no action required.
		case wsOpcodeClose:
			// Echo the close per RFC 6455 §5.5.1, then signal EOF.
			_ = c.writeFrame(wsOpcodeClose, payload)
			return 0, io.EOF
		case wsOpcodeText:
			// MQTT-over-WS mandates binary; a text frame from a
			// client is a protocol violation. Close + EOF.
			_ = c.writeFrame(wsOpcodeClose, nil)
			return 0, errors.New("mqtt/ws: text frame rejected (MQTT requires binary)")
		default:
			// Unknown / reserved opcode — terminate per §5.2.
			_ = c.writeFrame(wsOpcodeClose, nil)
			return 0, fmt.Errorf("mqtt/ws: unknown opcode 0x%x", opcode)
		}
	}
	n := copy(p, c.readBuf)
	c.readBuf = c.readBuf[n:]
	return n, nil
}

// readFramePayload reads one WebSocket frame and returns its
// unmasked payload plus the opcode. Caller interprets the opcode.
func (c *wsConn) readFramePayload() ([]byte, byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return nil, 0, err
	}
	fin := hdr[0]&0x80 != 0
	opcode := hdr[0] & 0x0F
	masked := hdr[1]&0x80 != 0
	// RFC 6455 §5.3: client-to-server frames MUST be masked.
	if !masked {
		return nil, 0, errors.New("mqtt/ws: unmasked client frame")
	}
	payloadLen := int64(hdr[1] & 0x7F)
	switch payloadLen {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return nil, 0, err
		}
		payloadLen = int64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return nil, 0, err
		}
		payloadLen = int64(binary.BigEndian.Uint64(ext[:]))
	}
	if payloadLen < 0 || payloadLen > wsFrameSizeLimit {
		return nil, 0, fmt.Errorf("mqtt/ws: frame payload %d exceeds limit %d", payloadLen, wsFrameSizeLimit)
	}
	var mask [4]byte
	if _, err := io.ReadFull(c.br, mask[:]); err != nil {
		return nil, 0, err
	}
	payload := make([]byte, payloadLen)
	if payloadLen > 0 {
		if _, err := io.ReadFull(c.br, payload); err != nil {
			return nil, 0, err
		}
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	// FIN is informational at the MQTT-over-WS layer: the next
	// Read call just reads the next frame when readBuf drains.
	_ = fin
	return payload, opcode, nil
}

// Write packs p as a single unmasked binary WebSocket frame.
// Short writes propagate: if the underlying net.Conn returns a
// partial write, the error is surfaced; the caller does not
// retry.
func (c *wsConn) Write(p []byte) (int, error) {
	if err := c.writeFrame(wsOpcodeBinary, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

// writeFrame assembles a WebSocket frame with the given opcode
// and payload and emits it in a single net.Conn.Write — matching
// the atomic-per-frame guarantee state.send relies on when
// bumping bytesSent.
func (c *wsConn) writeFrame(opcode byte, payload []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed && opcode != wsOpcodeClose {
		return net.ErrClosed
	}
	// Max header overhead: 1 opcode byte + 1 len byte + 8 extended-
	// length bytes. Server frames are unmasked (RFC 6455 §5.1), so
	// no mask key is appended.
	hdr := make([]byte, 0, 10+len(payload))
	hdr = append(hdr, 0x80|opcode) // FIN=1 + opcode
	switch {
	case len(payload) < 126:
		hdr = append(hdr, byte(len(payload)))
	case len(payload) <= 0xFFFF:
		hdr = append(hdr, 126)
		hdr = binary.BigEndian.AppendUint16(hdr, uint16(len(payload)))
	default:
		hdr = append(hdr, 127)
		hdr = binary.BigEndian.AppendUint64(hdr, uint64(len(payload)))
	}
	hdr = append(hdr, payload...)
	_, err := c.raw.Write(hdr)
	return err
}

// Close emits a close frame if the peer hasn't already and tears
// down the underlying conn. Safe for concurrent Close calls.
func (c *wsConn) Close() error {
	c.writeMu.Lock()
	if c.closed {
		c.writeMu.Unlock()
		return nil
	}
	c.closed = true
	c.writeMu.Unlock()
	_ = c.writeFrame(wsOpcodeClose, nil)
	return c.raw.Close()
}

// LocalAddr / RemoteAddr / SetDeadline family delegate to the
// underlying net.Conn so the rest of the listener (keep-alive
// read deadlines, owner registration) works unchanged.
func (c *wsConn) LocalAddr() net.Addr                { return c.raw.LocalAddr() }
func (c *wsConn) RemoteAddr() net.Addr               { return c.raw.RemoteAddr() }
func (c *wsConn) SetDeadline(t time.Time) error      { return c.raw.SetDeadline(t) }
func (c *wsConn) SetReadDeadline(t time.Time) error  { return c.raw.SetReadDeadline(t) }
func (c *wsConn) SetWriteDeadline(t time.Time) error { return c.raw.SetWriteDeadline(t) }

// wsHandshakeKey computes the Sec-WebSocket-Accept value for the
// client's Sec-WebSocket-Key per RFC 6455 §1.3.
func wsHandshakeKey(clientKey string) string {
	h := sha1.New() //nolint:gosec // RFC 6455 §1.3 mandates SHA-1 for the handshake — not used cryptographically.
	h.Write([]byte(clientKey))
	h.Write([]byte(wsAcceptGUID))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// serveWebSocketUpgrade handles one HTTP request, performs the
// RFC 6455 handshake, and dispatches the upgraded connection
// into the Listener's normal MQTT state machine. Non-Upgrade
// requests get a 426 so operators poking at the port see a
// descriptive error rather than a hang.
func (l *Listener) serveWebSocketUpgrade(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") ||
		!headerContainsToken(r.Header.Get("Connection"), "upgrade") {
		http.Error(w, "websocket upgrade required", http.StatusUpgradeRequired)
		return
	}
	if r.Header.Get("Sec-WebSocket-Version") != "13" {
		w.Header().Set("Sec-WebSocket-Version", "13")
		http.Error(w, "unsupported Sec-WebSocket-Version", http.StatusUpgradeRequired)
		return
	}
	clientKey := r.Header.Get("Sec-WebSocket-Key")
	if clientKey == "" {
		http.Error(w, "missing Sec-WebSocket-Key", http.StatusBadRequest)
		return
	}
	// MQTT 5.0 Section 6.1: the server MUST echo "mqtt" when the
	// client advertises it. If the client advertises something else
	// (or nothing), fall through anyway — some test clients omit
	// the header but still speak MQTT frames, and rejecting them
	// would reduce compatibility. The subprotocol is advisory.
	subproto := negotiateSubprotocol(r.Header.Values("Sec-WebSocket-Protocol"))

	// Hijack the underlying TCP conn before writing the response
	// — once we've accepted the upgrade, the HTTP layer is done.
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijack unsupported", http.StatusInternalServerError)
		return
	}
	raw, brw, err := hj.Hijack()
	if err != nil {
		http.Error(w, "hijack failed", http.StatusInternalServerError)
		return
	}
	// Write the 101 response directly over the hijacked conn so we
	// control header ordering + blank-line termination exactly as
	// RFC 6455 §4.2.2 requires.
	resp := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + wsHandshakeKey(clientKey) + "\r\n"
	if subproto != "" {
		resp += "Sec-WebSocket-Protocol: " + subproto + "\r\n"
	}
	resp += "\r\n"
	if _, err := raw.Write([]byte(resp)); err != nil {
		_ = raw.Close()
		return
	}
	_ = brw.Flush()
	ws := newWSConn(raw, brw.Reader)

	// Hand the upgraded conn to the same accept-plumbing a raw
	// TCP connection would take: register under Listener.conns
	// so Close can unwind it, then run handleConn.
	l.mu.Lock()
	if l.closing {
		l.mu.Unlock()
		_ = ws.Close()
		return
	}
	l.conns[ws] = struct{}{}
	l.wg.Add(1)
	l.mu.Unlock()
	go l.handleConn(ws)
}

// negotiateSubprotocol picks the first offered subprotocol that
// MQTT-over-WS recognises. Returns "" when the client offered none.
func negotiateSubprotocol(offered []string) string {
	for _, h := range offered {
		for _, tok := range splitHeaderList(h) {
			if strings.EqualFold(tok, wsSubprotocolMQTT) {
				return wsSubprotocolMQTT
			}
			// mosquitto's older clients send "mqttv3.1" / "mqttv3.1.1";
			// honour anything that starts with "mqtt" for compat.
			if strings.HasPrefix(strings.ToLower(tok), "mqtt") {
				return tok
			}
		}
	}
	return ""
}

// headerContainsToken reports whether one of the comma-separated
// tokens in v matches want case-insensitively.
func headerContainsToken(v, want string) bool {
	for _, tok := range splitHeaderList(v) {
		if strings.EqualFold(tok, want) {
			return true
		}
	}
	return false
}

// splitHeaderList splits a comma-separated header value and trims
// whitespace around each token.
func splitHeaderList(v string) []string {
	if v == "" {
		return nil
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

// ListenWebSocket starts an HTTP server on addr that accepts MQTT-
// over-WebSocket connections at path (conventional "/mqtt"). The
// server shares the Listener's context — Close cancels it and
// drains outstanding upgraded conns.
//
// Returns the actual listening net.Addr so tests can bind :0 and
// observe the allocated port. Options:
//   - WithTLS wraps the WebSocket listener in TLS (wss://). Mirrors
//     the TCP listener's WithTLS so operators can serve both on
//     distinct ports with the same *tls.Config.
func (l *Listener) ListenWebSocket(addr, path string, opts ...ListenOption) (net.Addr, error) {
	cfg := listenOpts{}
	for _, o := range opts {
		o(&cfg)
	}
	if path == "" {
		path = "/mqtt"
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
		return nil, fmt.Errorf("mqtt/ws: listen %s: %w", addr, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc(path, l.serveWebSocketUpgrade)
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	l.mu.Lock()
	l.wsServers = append(l.wsServers, srv)
	l.mu.Unlock()

	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		// http.Server.Serve returns ErrServerClosed when Shutdown
		// fires during Listener.Close — that's not a failure.
		if err := srv.Serve(nl); err != nil && !errors.Is(err, http.ErrServerClosed) {
			// Nothing more actionable at this layer; the accept
			// loop is dead, but the Listener keeps serving its
			// other transports.
			_ = err
		}
	}()
	return nl.Addr(), nil
}
