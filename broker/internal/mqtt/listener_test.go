package mqtt_test

import (
	"net"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/mqtt"
	"github.com/jedi-knights/holocron/broker/internal/session"
)

// newTestListener starts a listener on a free port and returns the
// address + a cleanup that shuts it down.
func newTestListener(t *testing.T) (string, *session.Store, func()) {
	t.Helper()
	sessions := session.NewStore()
	l := mqtt.NewListener(sessions)
	addr, err := l.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	cleanup := func() { _ = l.Close() }
	return addr.String(), sessions, cleanup
}

// encodeConnectWire builds a full CONNECT packet bytes (fixed +
// variable header + payload) for the test client to write. Keeps
// tests independent of any Encode helper the production package
// might later add for CONNECT.
func encodeConnectWire(t *testing.T, clientID string, cleanStart bool) []byte {
	t.Helper()
	body := []byte{}
	body = appendUTF8(body, "MQTT")
	body = append(body, 5) // MQTT 5.0
	var flags byte
	if cleanStart {
		flags = 0x02
	}
	body = append(body, flags)
	body = appendUint16(body, 30) // keep-alive seconds
	body = appendVarint(body, 0)  // no properties
	body = appendUTF8(body, clientID)

	packet := []byte{byte(mqtt.PacketConnect) << 4}
	packet = appendVarint(packet, uint32(len(body)))
	return append(packet, body...)
}

// TestListener_Connect_Success is the slice-2 acceptance: a well-
// formed MQTT 5.0 CONNECT + ClientID yields CONNACK with
// ReasonSuccess, SessionPresent=false, and the session appears in
// the store attached.
func TestListener_Connect_Success(t *testing.T) {
	// Arrange
	addr, sessions, cleanup := newTestListener(t)
	defer cleanup()

	// Act
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write(encodeConnectWire(t, "client-1", true)); err != nil {
		t.Fatalf("write connect: %v", err)
	}
	resp := readPacket(t, conn)

	// Assert
	if resp.Type != mqtt.PacketConnack {
		t.Fatalf("response type: got %v, want CONNACK", resp.Type)
	}
	// Variable header: flags byte 0, reason byte 1.
	if resp.Body[0] != 0x00 {
		t.Errorf("SessionPresent: got 0x%02x, want 0x00", resp.Body[0])
	}
	if mqtt.ReasonCode(resp.Body[1]) != mqtt.ReasonSuccess {
		t.Errorf("Reason: got 0x%02x, want Success", resp.Body[1])
	}
	// The session should be attached.
	if !sessions.IsAttached("client-1") {
		t.Error("session not attached after CONNACK")
	}
}

// TestListener_Connect_UnsupportedVersion rejects a CONNECT whose
// Protocol Version is not 5 with CONNACK Reason=0x84.
func TestListener_Connect_UnsupportedVersion(t *testing.T) {
	// Arrange
	addr, _, cleanup := newTestListener(t)
	defer cleanup()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Build a CONNECT that lies about the version (0x04 = MQTT 3.1.1).
	body := appendUTF8(nil, "MQTT")
	body = append(body, 4)
	body = append(body, 0x02)
	body = appendUint16(body, 30)
	body = appendVarint(body, 0)
	body = appendUTF8(body, "c")
	packet := []byte{byte(mqtt.PacketConnect) << 4}
	packet = appendVarint(packet, uint32(len(body)))
	packet = append(packet, body...)

	// Act
	if _, err := conn.Write(packet); err != nil {
		t.Fatalf("write: %v", err)
	}
	resp := readPacket(t, conn)

	// Assert
	if mqtt.ReasonCode(resp.Body[1]) != mqtt.ReasonUnsupportedProtocolVersion {
		t.Errorf("Reason: got 0x%02x, want 0x84 UnsupportedProtocolVersion", resp.Body[1])
	}
}

// TestListener_Disconnect_ReleasesSession verifies the release path:
// after a client sends DISCONNECT (or closes the socket), the
// session store marks the session detached, so a subsequent
// IsAttached returns false.
func TestListener_Disconnect_ReleasesSession(t *testing.T) {
	// Arrange
	addr, sessions, cleanup := newTestListener(t)
	defer cleanup()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, err := conn.Write(encodeConnectWire(t, "c-dc", true)); err != nil {
		t.Fatalf("write connect: %v", err)
	}
	_ = readPacket(t, conn)
	if !sessions.IsAttached("c-dc") {
		t.Fatal("precondition: session not attached after CONNACK")
	}

	// Act — send DISCONNECT (type=14, remaining-length=0).
	if _, err := conn.Write([]byte{byte(mqtt.PacketDisconnect) << 4, 0x00}); err != nil {
		t.Fatalf("write disconnect: %v", err)
	}
	// Server closes its side; give the handler a moment to Release.
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		if !sessions.IsAttached("c-dc") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Assert
	if sessions.IsAttached("c-dc") {
		t.Error("session still attached after DISCONNECT")
	}
}

// TestListener_Ping_RoundTrip confirms PINGREQ gets a PINGRESP — the
// smallest-possible frame exchange that proves the listener keeps
// reading past CONNACK.
func TestListener_Ping_RoundTrip(t *testing.T) {
	// Arrange
	addr, _, cleanup := newTestListener(t)
	defer cleanup()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write(encodeConnectWire(t, "pinger", true)); err != nil {
		t.Fatalf("write connect: %v", err)
	}
	_ = readPacket(t, conn)

	// Act — PINGREQ.
	if _, err := conn.Write([]byte{byte(mqtt.PacketPingreq) << 4, 0x00}); err != nil {
		t.Fatalf("write pingreq: %v", err)
	}
	resp := readPacket(t, conn)

	// Assert
	if resp.Type != mqtt.PacketPingresp {
		t.Errorf("response type: got %v, want PINGRESP", resp.Type)
	}
	if len(resp.Body) != 0 {
		t.Errorf("PINGRESP body: got %x, want empty", resp.Body)
	}
}

// TestListener_SessionTakeover_Rejected confirms slice-2's
// simplification: a second CONNECT with an already-attached Client
// ID is rejected with SessionTakenOver. Slice 7 adds proper
// takeover semantics; until then, clients must disconnect cleanly
// before reconnecting.
func TestListener_SessionTakeover_Rejected(t *testing.T) {
	// Arrange
	addr, _, cleanup := newTestListener(t)
	defer cleanup()
	c1, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial 1: %v", err)
	}
	defer c1.Close()
	if _, err := c1.Write(encodeConnectWire(t, "dup", true)); err != nil {
		t.Fatalf("write 1: %v", err)
	}
	_ = readPacket(t, c1)

	// Act — second conn with same ClientID.
	c2, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial 2: %v", err)
	}
	defer c2.Close()
	if _, err := c2.Write(encodeConnectWire(t, "dup", true)); err != nil {
		t.Fatalf("write 2: %v", err)
	}
	resp := readPacket(t, c2)

	// Assert
	if mqtt.ReasonCode(resp.Body[1]) != mqtt.ReasonSessionTakenOver {
		t.Errorf("Reason: got 0x%02x, want SessionTakenOver", resp.Body[1])
	}
}

// --- helpers ---

// readPacket pulls one MQTT frame off conn. Mirrors ReadFrame but
// lives in the test file so tests do not depend on internals we
// may change.
func readPacket(t *testing.T, conn net.Conn) mqtt.Frame {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	// One byte: type + flags.
	hdr := make([]byte, 1)
	if _, err := conn.Read(hdr); err != nil {
		t.Fatalf("read header: %v", err)
	}
	// Variable Byte Integer remaining length.
	var remaining uint32
	var multiplier uint32 = 1
	for i := 0; i < 4; i++ {
		b := make([]byte, 1)
		if _, err := conn.Read(b); err != nil {
			t.Fatalf("read remaining length: %v", err)
		}
		remaining += uint32(b[0]&0x7F) * multiplier
		if b[0]&0x80 == 0 {
			break
		}
		multiplier <<= 7
	}
	body := make([]byte, remaining)
	if remaining > 0 {
		if _, err := conn.Read(body); err != nil {
			t.Fatalf("read body: %v", err)
		}
	}
	return mqtt.Frame{
		Type:  mqtt.PacketType(hdr[0] >> 4),
		Flags: hdr[0] & 0x0F,
		Body:  body,
	}
}

func appendUTF8(dst []byte, s string) []byte {
	dst = appendUint16(dst, uint16(len(s)))
	return append(dst, s...)
}

func appendUint16(dst []byte, v uint16) []byte {
	return append(dst, byte(v>>8), byte(v))
}

func appendVarint(dst []byte, v uint32) []byte {
	for {
		b := byte(v & 0x7F)
		v >>= 7
		if v != 0 {
			b |= 0x80
		}
		dst = append(dst, b)
		if v == 0 {
			return dst
		}
	}
}
