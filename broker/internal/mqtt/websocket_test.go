package mqtt_test

import (
	"bufio"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/mqtt"
	"github.com/jedi-knights/holocron/broker/internal/pubsub"
	"github.com/jedi-knights/holocron/broker/internal/session"
)

// TestListener_WebSocket_HandshakeAndRoundTrip is the slice-46
// acceptance: a WebSocket client that negotiates the "mqtt"
// subprotocol can CONNECT and receive a CONNACK over the upgraded
// stream, with the MQTT bytes carried as WebSocket binary frames.
// Covers the full handshake (Upgrade + Sec-WebSocket-Accept) and
// the Read/Write masking adapter.
func TestListener_WebSocket_HandshakeAndRoundTrip(t *testing.T) {
	// Arrange — Listener with router + session store; bind the WS
	// listener on :0 so the port is picked for us.
	sessions := session.NewStore()
	router := pubsub.NewRouter()
	l := mqtt.NewListener(sessions)
	l.SetRouter(router)
	addr, err := l.ListenWebSocket("127.0.0.1:0", "/mqtt")
	if err != nil {
		t.Fatalf("ListenWebSocket: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })

	// Dial a raw TCP conn and drive the HTTP Upgrade handshake by
	// hand so we can observe the 101 response + echoed subprotocol.
	conn, err := net.Dial("tcp", addr.String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Build a random Sec-WebSocket-Key per RFC 6455 §4.1.
	keyRaw := make([]byte, 16)
	if _, err := rand.Read(keyRaw); err != nil {
		t.Fatalf("rand: %v", err)
	}
	wsKey := base64.StdEncoding.EncodeToString(keyRaw)

	// Act — send the Upgrade request.
	req := "GET /mqtt HTTP/1.1\r\n" +
		"Host: " + addr.String() + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		"Sec-WebSocket-Protocol: mqtt\r\n" +
		"Sec-WebSocket-Key: " + wsKey + "\r\n" +
		"\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("write upgrade: %v", err)
	}

	// Assert — 101 Switching Protocols with the right headers.
	r := bufio.NewReader(conn)
	resp, err := http.ReadResponse(r, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("read upgrade response: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade status: got %d, want 101", resp.StatusCode)
	}
	if !strings.EqualFold(resp.Header.Get("Upgrade"), "websocket") {
		t.Errorf("Upgrade header: got %q, want websocket", resp.Header.Get("Upgrade"))
	}
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got != "mqtt" {
		t.Errorf("Sec-WebSocket-Protocol: got %q, want mqtt", got)
	}

	// Act 2 — send a CONNECT packet as a masked binary WS frame
	// and read back the server's unmasked binary frame carrying
	// CONNACK.
	connectMQTT := buildConnectFrame(t, "ws-client-1")
	if _, err := conn.Write(encodeClientBinaryFrame(t, connectMQTT)); err != nil {
		t.Fatalf("write CONNECT frame: %v", err)
	}

	// Assert — first server frame is an unmasked binary carrying
	// the CONNACK (packet type 0x20).
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	opcode, payload, err := readServerFrame(r)
	if err != nil {
		t.Fatalf("read server frame: %v", err)
	}
	if opcode != 0x2 {
		t.Fatalf("server opcode: got 0x%x, want 0x2 (binary)", opcode)
	}
	if len(payload) == 0 {
		t.Fatal("server frame payload: empty, want CONNACK")
	}
	if got := payload[0] >> 4; got != byte(mqtt.PacketConnack) {
		t.Fatalf("server frame payload: got type 0x%x, want CONNACK (0x2)", got)
	}
}

// buildConnectFrame produces a minimal MQTT 5.0 CONNECT packet
// for clientID — mirrors the helper in listener_test.go but
// inlined here to keep the WebSocket test self-contained.
func buildConnectFrame(t *testing.T, clientID string) []byte {
	t.Helper()
	variableHeader := []byte{
		0x00, 0x04, 'M', 'Q', 'T', 'T', // Protocol Name
		0x05,       // Protocol Version (MQTT 5.0)
		0x02,       // Connect Flags: CleanStart
		0x00, 0x3C, // Keep Alive 60s
		0x00, // Properties length = 0
	}
	// Payload: ClientID only (length-prefixed UTF-8).
	payload := make([]byte, 0, 2+len(clientID))
	payload = append(payload, byte(len(clientID)>>8), byte(len(clientID)))
	payload = append(payload, clientID...)

	body := append(variableHeader, payload...)
	// Fixed header: CONNECT (1 << 4) + remaining length as varint.
	frame := []byte{0x10}
	frame = appendMQTTVarint(frame, uint32(len(body)))
	frame = append(frame, body...)
	return frame
}

// appendMQTTVarint appends n to buf using MQTT 5.0 Section 1.5.5
// Variable Byte Integer encoding.
func appendMQTTVarint(buf []byte, n uint32) []byte {
	for {
		b := byte(n & 0x7F)
		n >>= 7
		if n > 0 {
			b |= 0x80
		}
		buf = append(buf, b)
		if n == 0 {
			return buf
		}
	}
}

// encodeClientBinaryFrame wraps payload as an RFC-6455 binary
// frame with masking — the client-to-server direction requires a
// mask per §5.3.
func encodeClientBinaryFrame(t *testing.T, payload []byte) []byte {
	t.Helper()
	frame := []byte{0x82} // FIN=1 + opcode=0x2 (binary)
	// Length + mask-bit set.
	switch {
	case len(payload) < 126:
		frame = append(frame, 0x80|byte(len(payload)))
	case len(payload) <= 0xFFFF:
		frame = append(frame, 0x80|126)
		frame = binary.BigEndian.AppendUint16(frame, uint16(len(payload)))
	default:
		frame = append(frame, 0x80|127)
		frame = binary.BigEndian.AppendUint64(frame, uint64(len(payload)))
	}
	// Mask key.
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		t.Fatalf("rand mask: %v", err)
	}
	frame = append(frame, mask[:]...)
	// Masked payload.
	masked := make([]byte, len(payload))
	for i, b := range payload {
		masked[i] = b ^ mask[i%4]
	}
	frame = append(frame, masked...)
	return frame
}

// readServerFrame reads one RFC-6455 frame from r and returns
// (opcode, unmasked payload). Server-to-client frames are
// unmasked, so the implementation is a direct read.
func readServerFrame(r *bufio.Reader) (byte, []byte, error) {
	var hdr [2]byte
	if _, err := r.Read(hdr[:1]); err != nil {
		return 0, nil, err
	}
	if _, err := r.Read(hdr[1:]); err != nil {
		return 0, nil, err
	}
	opcode := hdr[0] & 0x0F
	payloadLen := int64(hdr[1] & 0x7F)
	switch payloadLen {
	case 126:
		var ext [2]byte
		if _, err := r.Read(ext[:]); err != nil {
			return 0, nil, err
		}
		payloadLen = int64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := r.Read(ext[:]); err != nil {
			return 0, nil, err
		}
		payloadLen = int64(binary.BigEndian.Uint64(ext[:]))
	}
	payload := make([]byte, payloadLen)
	for read := int64(0); read < payloadLen; {
		n, err := r.Read(payload[read:])
		if err != nil {
			return 0, nil, err
		}
		read += int64(n)
	}
	return opcode, payload, nil
}

// TestListener_WebSocket_RejectsNonUpgrade ensures a plain HTTP GET
// to the WebSocket endpoint returns 426 Upgrade Required rather
// than hanging.
func TestListener_WebSocket_RejectsNonUpgrade(t *testing.T) {
	sessions := session.NewStore()
	l := mqtt.NewListener(sessions)
	addr, err := l.ListenWebSocket("127.0.0.1:0", "/mqtt")
	if err != nil {
		t.Fatalf("ListenWebSocket: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })

	resp, err := http.Get("http://" + addr.String() + "/mqtt")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUpgradeRequired {
		t.Errorf("status: got %d, want 426", resp.StatusCode)
	}
}

// TestWebSocketHandshakeKey pins the Sec-WebSocket-Accept hash
// against the RFC 6455 §1.3 example so a future refactor that
// drops the GUID or swaps the digest is caught immediately.
func TestWebSocketHandshakeKey(t *testing.T) {
	// RFC 6455 §1.3 worked example.
	const clientKey = "dGhlIHNhbXBsZSBub25jZQ=="
	const wantAccept = "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
	sessions := session.NewStore()
	l := mqtt.NewListener(sessions)
	addr, err := l.ListenWebSocket("127.0.0.1:0", "/mqtt")
	if err != nil {
		t.Fatalf("ListenWebSocket: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })

	conn, err := net.Dial("tcp", addr.String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	req := "GET /mqtt HTTP/1.1\r\n" +
		"Host: " + addr.String() + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		"Sec-WebSocket-Key: " + clientKey + "\r\n" +
		"\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("write: %v", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if got := resp.Header.Get("Sec-WebSocket-Accept"); got != wantAccept {
		t.Errorf("Sec-WebSocket-Accept: got %q, want %q", got, wantAccept)
	}
}
