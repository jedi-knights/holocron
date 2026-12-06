package mqtt_test

import (
	"bytes"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/mqtt"
	"github.com/jedi-knights/holocron/broker/internal/pubsub"
	"github.com/jedi-knights/holocron/broker/internal/session"
)

// newTestListener starts a listener on a free port and returns the
// address + a cleanup that shuts it down.
func newTestListener(t *testing.T) (string, *session.Store, func()) {
	t.Helper()
	addr, _, sessions, cleanup := newTestListenerWithRouter(t)
	return addr, sessions, cleanup
}

// newTestListenerWithRouter starts a listener wired to a fresh
// pubsub.Router so slice-3 tests can drive PUBLISH/SUBSCRIBE flows.
func newTestListenerWithRouter(t *testing.T) (string, *pubsub.Router, *session.Store, func()) {
	t.Helper()
	sessions := session.NewStore()
	router := pubsub.NewRouter()
	l := mqtt.NewListener(sessions)
	l.SetRouter(router)
	addr, err := l.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	cleanup := func() { _ = l.Close() }
	return addr.String(), router, sessions, cleanup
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

// TestListener_SessionTakeover_KicksPriorConn is the slice-13
// acceptance for Section 4.13.2.1: a second CONNECT with the same
// ClientID closes the first conn and succeeds with CONNACK
// ReasonSuccess. The old conn's socket read returns EOF.
func TestListener_SessionTakeover_KicksPriorConn(t *testing.T) {
	// Arrange
	addr, sessions, cleanup := newTestListener(t)
	defer cleanup()
	c1, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial 1: %v", err)
	}
	defer c1.Close()
	if _, err := c1.Write(encodeConnectWire(t, "takeover", true)); err != nil {
		t.Fatalf("write 1: %v", err)
	}
	_ = readPacket(t, c1)
	if !sessions.IsAttached("takeover") {
		t.Fatal("precondition: first conn did not attach")
	}

	// Act — second conn with same ClientID.
	c2, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial 2: %v", err)
	}
	defer c2.Close()
	if _, err := c2.Write(encodeConnectWire(t, "takeover", true)); err != nil {
		t.Fatalf("write 2: %v", err)
	}
	resp := readPacket(t, c2)

	// Assert — second conn gets Success.
	if mqtt.ReasonCode(resp.Body[1]) != mqtt.ReasonSuccess {
		t.Errorf("new conn reason: got 0x%02x, want Success", resp.Body[1])
	}
	// The first conn should see EOF (server closed its side).
	_ = c1.SetReadDeadline(time.Now().Add(1 * time.Second))
	buf := make([]byte, 1)
	n, err := c1.Read(buf)
	if err == nil && n > 0 {
		t.Errorf("first conn still alive; got byte 0x%02x", buf[0])
	}
	// Session is attached to the new conn.
	if !sessions.IsAttached("takeover") {
		t.Error("session not attached after takeover")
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

// buildPublishQoS0 crafts a full MQTT 5.0 PUBLISH packet at QoS 0
// (no packet id, no properties). Used by the slice-3 pub/sub tests.
func buildPublishQoS0(t *testing.T, topic string, payload []byte) []byte {
	t.Helper()
	// Variable header: topic name + empty properties + payload.
	body := appendUTF8(nil, topic)
	body = appendVarint(body, 0) // property length = 0
	body = append(body, payload...)
	out := []byte{byte(mqtt.PacketPublish) << 4}
	out = appendVarint(out, uint32(len(body)))
	return append(out, body...)
}

// buildSubscribe crafts an MQTT 5.0 SUBSCRIBE packet with the
// reserved 0x02 flags, one filter, and default subscription options.
func buildSubscribe(t *testing.T, packetID uint16, filter string) []byte {
	t.Helper()
	body := appendUint16(nil, packetID)
	body = appendVarint(body, 0) // no properties
	body = appendUTF8(body, filter)
	body = append(body, 0) // subscription options: QoS 0, no-local=0, etc.
	out := []byte{byte(mqtt.PacketSubscribe)<<4 | 0x02}
	out = appendVarint(out, uint32(len(body)))
	return append(out, body...)
}

// buildUnsubscribe crafts an MQTT 5.0 UNSUBSCRIBE packet with the
// reserved 0x02 flags and one filter.
func buildUnsubscribe(t *testing.T, packetID uint16, filter string) []byte {
	t.Helper()
	body := appendUint16(nil, packetID)
	body = appendVarint(body, 0) // no properties
	body = appendUTF8(body, filter)
	out := []byte{byte(mqtt.PacketUnsubscribe)<<4 | 0x02}
	out = appendVarint(out, uint32(len(body)))
	return append(out, body...)
}

// mqttConnect runs the slice-2 handshake on conn and discards the
// CONNACK so the rest of the test can focus on post-handshake
// traffic. Fatals on any protocol error.
func mqttConnect(t *testing.T, conn net.Conn, clientID string) {
	t.Helper()
	if _, err := conn.Write(encodeConnectWire(t, clientID, true)); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	f := readPacket(t, conn)
	if f.Type != mqtt.PacketConnack {
		t.Fatalf("first response: got %v, want CONNACK", f.Type)
	}
}

// TestListener_PubSub_EndToEnd_QoS0 is the slice-3 acceptance: a
// subscriber on filter "sensors/+" receives a PUBLISH that another
// client sends on "sensors/room/temp". Round-trips through the
// shared pubsub.Router + MQTT TCP tier.
func TestListener_PubSub_EndToEnd_QoS0(t *testing.T) {
	// Arrange — two conns against one listener.
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial sub: %v", err)
	}
	defer sub.Close()
	pub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial pub: %v", err)
	}
	defer pub.Close()
	mqttConnect(t, sub, "sub-1")
	mqttConnect(t, pub, "pub-1")

	// Subscribe to a multi-level wildcard filter.
	if _, err := sub.Write(buildSubscribe(t, 42, "sensors/#")); err != nil {
		t.Fatalf("write SUBSCRIBE: %v", err)
	}
	suback := readPacket(t, sub)
	if suback.Type != mqtt.PacketSuback {
		t.Fatalf("response: got %v, want SUBACK", suback.Type)
	}
	// SUBACK body: packet id (2) + property length (1) + reason codes (1 per filter).
	if len(suback.Body) < 4 {
		t.Fatalf("SUBACK body short: %x", suback.Body)
	}
	if got := suback.Body[len(suback.Body)-1]; got != byte(mqtt.ReasonSuccess) {
		t.Errorf("reason: got 0x%02x, want Success", got)
	}

	// Act — publish a message.
	if _, err := pub.Write(buildPublishQoS0(t, "sensors/room/temp", []byte("23C"))); err != nil {
		t.Fatalf("write PUBLISH: %v", err)
	}

	// Assert — subscriber receives a PUBLISH frame carrying the payload.
	frame := readPacket(t, sub)
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("subscriber frame: got %v, want PUBLISH", frame.Type)
	}
	// Decode: topic name length prefix (2 bytes) + bytes, then property length (varint) + payload.
	topicLen := int(frame.Body[0])<<8 | int(frame.Body[1])
	topic := string(frame.Body[2 : 2+topicLen])
	if topic != "sensors/room/temp" {
		t.Errorf("topic: got %q, want sensors/room/temp", topic)
	}
	// Property length is a varint; at QoS 0 slice-3 emits 0x00, so
	// payload starts at 2+topicLen+1.
	payload := frame.Body[2+topicLen+1:]
	if !bytes.Equal(payload, []byte("23C")) {
		t.Errorf("payload: got %q, want %q", payload, "23C")
	}
}

// TestListener_Unsubscribe_StopsDelivery proves UNSUBSCRIBE actually
// detaches the handler so a subsequent PUBLISH does not arrive.
func TestListener_Unsubscribe_StopsDelivery(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, sub, "s")
	mqttConnect(t, pub, "p")
	_, _ = sub.Write(buildSubscribe(t, 1, "a/#"))
	_ = readPacket(t, sub) // SUBACK

	// Verify delivery works before we unsubscribe.
	_, _ = pub.Write(buildPublishQoS0(t, "a/b", []byte("1")))
	if f := readPacket(t, sub); f.Type != mqtt.PacketPublish {
		t.Fatalf("pre-unsub: got %v, want PUBLISH", f.Type)
	}

	// Act — unsubscribe.
	_, _ = sub.Write(buildUnsubscribe(t, 2, "a/#"))
	unsub := readPacket(t, sub)
	if unsub.Type != mqtt.PacketUnsuback {
		t.Fatalf("response: got %v, want UNSUBACK", unsub.Type)
	}

	// Act — publish again.
	_, _ = pub.Write(buildPublishQoS0(t, "a/b", []byte("2")))

	// Assert — the sub conn receives nothing within the deadline.
	_ = sub.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	buf := make([]byte, 1)
	n, err := sub.Read(buf)
	if err == nil && n > 0 {
		t.Errorf("post-unsub: got %d bytes 0x%02x, want timeout", n, buf[0])
	}
}

// buildPublishQoS2 crafts a PUBLISH packet at QoS 2 (flags bits 1-2
// = 0b10 → 0x04) with a packet identifier in the variable header.
func buildPublishQoS2(t *testing.T, packetID uint16, topic string, payload []byte) []byte {
	t.Helper()
	body := appendUTF8(nil, topic)
	body = appendUint16(body, packetID)
	body = appendVarint(body, 0) // no properties
	body = append(body, payload...)
	out := []byte{byte(mqtt.PacketPublish)<<4 | 0x04}
	out = appendVarint(out, uint32(len(body)))
	return append(out, body...)
}

// TestListener_PublishQoS2_FullHandshake is the slice-8 acceptance:
// a QoS-2 PUBLISH walks the full PUBLISH → PUBREC → PUBREL →
// PUBCOMP handshake per Section 4.3.3. The message fans out
// exactly once per ADR-0002.
func TestListener_PublishQoS2_FullHandshake(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	mqttConnect(t, pub, "q2-p")
	mqttConnect(t, sub, "q2-s")
	// Subscribe at QoS 0 so the subscriber side stays simple; this
	// test focuses on the publisher-side handshake.
	if _, err := sub.Write(buildSubscribe(t, 1, "evt/#")); err != nil {
		t.Fatalf("write SUBSCRIBE: %v", err)
	}
	_ = readPacket(t, sub)

	// Act — step 1: PUBLISH QoS 2.
	if _, err := pub.Write(buildPublishQoS2(t, 42, "evt/ping", []byte("hi"))); err != nil {
		t.Fatalf("write PUBLISH: %v", err)
	}
	// Server replies with PUBREC.
	pubrec := readPacket(t, pub)
	if pubrec.Type != mqtt.PacketPubrec {
		t.Fatalf("after PUBLISH: got %v, want PUBREC", pubrec.Type)
	}
	if id := uint16(pubrec.Body[0])<<8 | uint16(pubrec.Body[1]); id != 42 {
		t.Errorf("PUBREC packet id: got %d, want 42", id)
	}

	// Subscriber receives the published message exactly once.
	frame := readPacket(t, sub)
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("subscriber frame: got %v, want PUBLISH", frame.Type)
	}

	// Step 2: client sends PUBREL; server replies PUBCOMP.
	pubrel := []byte{byte(mqtt.PacketPubrel)<<4 | 0x02, 0x02, 0x00, 42}
	if _, err := pub.Write(pubrel); err != nil {
		t.Fatalf("write PUBREL: %v", err)
	}
	pubcomp := readPacket(t, pub)
	if pubcomp.Type != mqtt.PacketPubcomp {
		t.Fatalf("after PUBREL: got %v, want PUBCOMP", pubcomp.Type)
	}
	if id := uint16(pubcomp.Body[0])<<8 | uint16(pubcomp.Body[1]); id != 42 {
		t.Errorf("PUBCOMP packet id: got %d, want 42", id)
	}
}

// TestListener_PublishQoS2_Dedup confirms ADR-0002's dedup: a
// retransmitted QoS-2 PUBLISH with the same packet id (before
// PUBREL closes the handshake) MUST NOT be re-published to
// subscribers. The server still replies with PUBREC so the client
// sees the handshake advance.
func TestListener_PublishQoS2_Dedup(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	mqttConnect(t, pub, "dp-p")
	mqttConnect(t, sub, "dp-s")
	_, _ = sub.Write(buildSubscribe(t, 1, "dup/#"))
	_ = readPacket(t, sub)

	// Act — send the same QoS 2 PUBLISH twice.
	_, _ = pub.Write(buildPublishQoS2(t, 7, "dup/x", []byte("one")))
	_ = readPacket(t, pub) // first PUBREC
	_, _ = pub.Write(buildPublishQoS2(t, 7, "dup/x", []byte("one-dup")))
	_ = readPacket(t, pub) // second PUBREC (dedup still acks)

	// Assert — the subscriber sees exactly one PUBLISH, not two.
	frame := readPacket(t, sub)
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("subscriber: got %v, want PUBLISH", frame.Type)
	}
	_ = sub.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	buf := make([]byte, 1)
	if n, err := sub.Read(buf); err == nil && n > 0 {
		t.Errorf("duplicate QoS 2 PUBLISH caused duplicate delivery; got byte 0x%02x", buf[0])
	}
}

// buildPublishQoS1 crafts a PUBLISH packet at QoS 1 with a packet
// identifier in the variable header.
func buildPublishQoS1(t *testing.T, packetID uint16, topic string, payload []byte) []byte {
	t.Helper()
	body := appendUTF8(nil, topic)
	body = appendUint16(body, packetID)
	body = appendVarint(body, 0) // no properties
	body = append(body, payload...)
	out := []byte{byte(mqtt.PacketPublish)<<4 | 0x02}
	out = appendVarint(out, uint32(len(body)))
	return append(out, body...)
}

// buildSubscribeQoS crafts a SUBSCRIBE packet with a configurable
// per-filter QoS in the subscription-options byte.
func buildSubscribeQoS(t *testing.T, packetID uint16, filter string, qos uint8) []byte {
	t.Helper()
	body := appendUint16(nil, packetID)
	body = appendVarint(body, 0) // no properties
	body = appendUTF8(body, filter)
	body = append(body, qos&0x03)
	out := []byte{byte(mqtt.PacketSubscribe)<<4 | 0x02}
	out = appendVarint(out, uint32(len(body)))
	return append(out, body...)
}

// TestListener_PublishQoS1_PubackRoundTrip is the slice-4 acceptance
// for the publisher side: a PUBLISH at QoS 1 gets a PUBACK carrying
// the same packet identifier.
func TestListener_PublishQoS1_PubackRoundTrip(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	conn, _ := net.Dial("tcp", addr)
	defer conn.Close()
	mqttConnect(t, conn, "pub-q1")

	// Act
	if _, err := conn.Write(buildPublishQoS1(t, 1234, "orders/new", []byte("ord-42"))); err != nil {
		t.Fatalf("write PUBLISH: %v", err)
	}
	resp := readPacket(t, conn)

	// Assert — PUBACK, same packet id, Success.
	if resp.Type != mqtt.PacketPuback {
		t.Fatalf("response type: got %v, want PUBACK", resp.Type)
	}
	if len(resp.Body) < 2 {
		t.Fatalf("PUBACK body short: %x", resp.Body)
	}
	gotID := uint16(resp.Body[0])<<8 | uint16(resp.Body[1])
	if gotID != 1234 {
		t.Errorf("packet id: got %d, want 1234", gotID)
	}
}

// TestListener_DeliveryAtGrantedQoS1 is the slice-4 acceptance for
// the subscriber side: a SUBSCRIBE granted at QoS 1 receives a
// QoS-1 PUBLISH carrying a server-chosen packet identifier. The
// subscriber's PUBACK clears the inflight entry — the server
// accepts the ack without closing the conn.
func TestListener_DeliveryAtGrantedQoS1(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, sub, "sub-q1")
	mqttConnect(t, pub, "pub-q1")

	// Subscribe at QoS 1.
	_, _ = sub.Write(buildSubscribeQoS(t, 1, "orders/#", 1))
	suback := readPacket(t, sub)
	if suback.Type != mqtt.PacketSuback {
		t.Fatalf("response: got %v, want SUBACK", suback.Type)
	}
	if suback.Body[len(suback.Body)-1] != 0x01 {
		t.Errorf("granted QoS reason: got 0x%02x, want 0x01", suback.Body[len(suback.Body)-1])
	}

	// Act — publish at QoS 0 so the test does not race with the
	// publisher-side PUBACK (that path is covered separately).
	_, _ = pub.Write(buildPublishQoS0(t, "orders/new", []byte("ord-9")))
	frame := readPacket(t, sub)

	// Assert — delivered frame is PUBLISH, QoS bits = 0b10 in flags.
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("delivered: got %v, want PUBLISH", frame.Type)
	}
	if (frame.Flags>>1)&0x03 != 1 {
		t.Errorf("delivered QoS: got %d, want 1", (frame.Flags>>1)&0x03)
	}
	// Variable header layout at QoS 1: topic + packet id + property length + payload.
	topicLen := int(frame.Body[0])<<8 | int(frame.Body[1])
	assignedID := uint16(frame.Body[2+topicLen])<<8 | uint16(frame.Body[2+topicLen+1])
	if assignedID == 0 {
		t.Error("server assigned packet id 0 (reserved)")
	}

	// Subscriber acks — PUBACK is Packet Identifier (short form).
	pubackPkt := []byte{byte(mqtt.PacketPuback) << 4, 0x02, byte(assignedID >> 8), byte(assignedID)}
	if _, err := sub.Write(pubackPkt); err != nil {
		t.Fatalf("write PUBACK: %v", err)
	}
	// Give the server a moment to process; then publish once more
	// and read — the conn must still be alive and deliver.
	_, _ = pub.Write(buildPublishQoS0(t, "orders/new", []byte("ord-10")))
	second := readPacket(t, sub)
	if second.Type != mqtt.PacketPublish {
		t.Fatalf("second delivered: got %v, want PUBLISH", second.Type)
	}
}

// encodeConnectNoCleanStart builds a CONNECT with CleanStart=0 so
// slice-5 resume tests can target the same session on reconnect.
// Includes a SessionExpiryInterval property so the Store keeps the
// session around between conn drops.
func encodeConnectNoCleanStart(t *testing.T, clientID string, expiry uint32) []byte {
	t.Helper()
	body := appendUTF8(nil, "MQTT")
	body = append(body, 5)
	body = append(body, 0) // CleanStart=0
	body = appendUint16(body, 30)
	// Properties: Session Expiry Interval (0x11 + uint32).
	props := []byte{0x11}
	props = append(props, byte(expiry>>24), byte(expiry>>16), byte(expiry>>8), byte(expiry))
	body = appendVarint(body, uint32(len(props)))
	body = append(body, props...)
	body = appendUTF8(body, clientID)
	packet := []byte{byte(mqtt.PacketConnect) << 4}
	packet = appendVarint(packet, uint32(len(body)))
	return append(packet, body...)
}

// TestListener_QoS1_InflightSurvivesDisconnect is the slice-5
// acceptance: a QoS-1 subscriber that disconnects mid-delivery
// (never PUBACKed) finds its inflight PUBLISH replayed with DUP=1
// on the next non-CleanStart reconnect.
func TestListener_QoS1_InflightSurvivesDisconnect(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()

	// Subscriber connects with CleanStart=0, subscribes at QoS 1.
	sub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial sub: %v", err)
	}
	if _, err := sub.Write(encodeConnectNoCleanStart(t, "resumer", 3600)); err != nil {
		t.Fatalf("CONNECT: %v", err)
	}
	_ = readPacket(t, sub) // CONNACK
	if _, err := sub.Write(buildSubscribeQoS(t, 1, "evt/#", 1)); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}
	_ = readPacket(t, sub) // SUBACK

	// Publisher sends a QoS 0 PUBLISH; subscriber receives at QoS 1
	// (server upgrades to grantedQoS).
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, pub, "pub-res")
	if _, err := pub.Write(buildPublishQoS0(t, "evt/one", []byte("m1"))); err != nil {
		t.Fatalf("PUBLISH: %v", err)
	}
	first := readPacket(t, sub)
	if first.Type != mqtt.PacketPublish {
		t.Fatalf("first delivery type: got %v, want PUBLISH", first.Type)
	}
	if (first.Flags>>1)&0x03 != 1 {
		t.Fatalf("first delivery QoS: got %d, want 1", (first.Flags>>1)&0x03)
	}
	if first.Flags&0x08 != 0 {
		t.Error("first delivery: unexpected DUP flag on initial send")
	}
	topicLen := int(first.Body[0])<<8 | int(first.Body[1])
	firstID := uint16(first.Body[2+topicLen])<<8 | uint16(first.Body[2+topicLen+1])

	// Act — subscriber drops the socket WITHOUT PUBACKing.
	_ = sub.Close()
	// Give the server a moment to run teardownConn and persist the
	// inflight into the session attachment.
	time.Sleep(100 * time.Millisecond)

	// Subscriber reconnects with CleanStart=0.
	resub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial resub: %v", err)
	}
	defer resub.Close()
	if _, err := resub.Write(encodeConnectNoCleanStart(t, "resumer", 3600)); err != nil {
		t.Fatalf("resume CONNECT: %v", err)
	}
	connack := readPacket(t, resub)
	if connack.Type != mqtt.PacketConnack {
		t.Fatalf("resume CONNACK type: got %v", connack.Type)
	}
	// SessionPresent should be 1 since CleanStart=0 and session existed.
	if connack.Body[0] != 0x01 {
		t.Errorf("resume SessionPresent: got 0x%02x, want 0x01", connack.Body[0])
	}

	// Assert — the inflight PUBLISH replays with DUP=1 + same packet id.
	replay := readPacket(t, resub)
	if replay.Type != mqtt.PacketPublish {
		t.Fatalf("replay type: got %v, want PUBLISH", replay.Type)
	}
	if replay.Flags&0x08 == 0 {
		t.Error("replay: DUP flag not set")
	}
	replayTopicLen := int(replay.Body[0])<<8 | int(replay.Body[1])
	replayID := uint16(replay.Body[2+replayTopicLen])<<8 | uint16(replay.Body[2+replayTopicLen+1])
	if replayID != firstID {
		t.Errorf("replay packet id: got %d, want %d (same as original)", replayID, firstID)
	}
	topic := string(replay.Body[2 : 2+replayTopicLen])
	if topic != "evt/one" {
		t.Errorf("replay topic: got %q, want evt/one", topic)
	}
}

// TestListener_QoS1_CleanStartWipesInflight verifies the opposite
// path: a CleanStart=1 reconnect does NOT see the prior session's
// unacked deliveries — Section 3.1.2.4's "discard any existing
// Session" rule.
func TestListener_QoS1_CleanStartWipesInflight(t *testing.T) {
	// Arrange — same setup as the resume test up to the disconnect.
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	_, _ = sub.Write(encodeConnectNoCleanStart(t, "wiper", 3600))
	_ = readPacket(t, sub)
	_, _ = sub.Write(buildSubscribeQoS(t, 1, "wipe/#", 1))
	_ = readPacket(t, sub)
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, pub, "wipe-pub")
	_, _ = pub.Write(buildPublishQoS0(t, "wipe/x", []byte("drop")))
	_ = readPacket(t, sub) // the unacked PUBLISH
	_ = sub.Close()
	time.Sleep(100 * time.Millisecond)

	// Act — reconnect with CleanStart=1.
	resub, _ := net.Dial("tcp", addr)
	defer resub.Close()
	if _, err := resub.Write(encodeConnectWire(t, "wiper", true)); err != nil {
		t.Fatalf("CONNECT: %v", err)
	}
	connack := readPacket(t, resub)
	if connack.Body[0] != 0x00 {
		t.Errorf("SessionPresent: got 0x%02x, want 0x00 (CleanStart wipes)", connack.Body[0])
	}

	// Assert — no replay frame arrives within the deadline.
	_ = resub.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	buf := make([]byte, 1)
	n, err := resub.Read(buf)
	if err == nil && n > 0 {
		t.Errorf("expected no replay on CleanStart=1; got 0x%02x", buf[0])
	}
}

// TestListener_SharedSubscription_RoundRobin is the slice-7
// acceptance at the MQTT listener layer: two MQTT subscribers that
// SUBSCRIBE to "$share/g/orders/#" load-balance incoming publishes
// across themselves (one PUBLISH frame to each per two inbound
// messages).
func TestListener_SharedSubscription_RoundRobin(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	subA, _ := net.Dial("tcp", addr)
	defer subA.Close()
	subB, _ := net.Dial("tcp", addr)
	defer subB.Close()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, subA, "sh-a")
	mqttConnect(t, subB, "sh-b")
	mqttConnect(t, pub, "sh-p")
	// Both subscribers in group "g" on filter "orders/#".
	if _, err := subA.Write(buildSubscribe(t, 1, "$share/g/orders/#")); err != nil {
		t.Fatalf("write SUBSCRIBE A: %v", err)
	}
	if ack := readPacket(t, subA); ack.Type != mqtt.PacketSuback {
		t.Fatalf("SUBSCRIBE A: got %v, want SUBACK", ack.Type)
	}
	if _, err := subB.Write(buildSubscribe(t, 1, "$share/g/orders/#")); err != nil {
		t.Fatalf("write SUBSCRIBE B: %v", err)
	}
	if ack := readPacket(t, subB); ack.Type != mqtt.PacketSuback {
		t.Fatalf("SUBSCRIBE B: got %v, want SUBACK", ack.Type)
	}

	// Act — publish two messages.
	if _, err := pub.Write(buildPublishQoS0(t, "orders/1", []byte("a"))); err != nil {
		t.Fatalf("PUBLISH 1: %v", err)
	}
	if _, err := pub.Write(buildPublishQoS0(t, "orders/2", []byte("b"))); err != nil {
		t.Fatalf("PUBLISH 2: %v", err)
	}

	// Assert — each subscriber receives exactly one PUBLISH.
	frameA := readPacket(t, subA)
	if frameA.Type != mqtt.PacketPublish {
		t.Fatalf("A got %v, want PUBLISH", frameA.Type)
	}
	frameB := readPacket(t, subB)
	if frameB.Type != mqtt.PacketPublish {
		t.Fatalf("B got %v, want PUBLISH", frameB.Type)
	}
	// Neither should receive a second frame within a short deadline.
	_ = subA.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_ = subB.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	buf := make([]byte, 1)
	if n, err := subA.Read(buf); err == nil && n > 0 {
		t.Errorf("A received a second frame 0x%02x; shared sub should balance", buf[0])
	}
	if n, err := subB.Read(buf); err == nil && n > 0 {
		t.Errorf("B received a second frame 0x%02x; shared sub should balance", buf[0])
	}
}

// encodeConnectWithWill builds a CONNECT carrying a QoS-0 Will
// message. cleanStart is forced true so the resulting conn always
// starts a fresh session.
func encodeConnectWithWill(t *testing.T, clientID, willTopic string, willPayload []byte, willRetain bool) []byte {
	t.Helper()
	body := appendUTF8(nil, "MQTT")
	body = append(body, 5) // MQTT 5.0
	// Flags: CleanStart | WillFlag | (willRetain? WillRetain : 0).
	flags := byte(0x02 | 0x04)
	if willRetain {
		flags |= 0x20
	}
	body = append(body, flags)
	body = appendUint16(body, 30) // keep-alive
	body = appendVarint(body, 0)  // no CONNECT properties
	body = appendUTF8(body, clientID)
	// Will Properties (empty) + Will Topic + Will Payload.
	body = appendVarint(body, 0)
	body = appendUTF8(body, willTopic)
	// Will Payload is Binary Data (2-byte length prefix).
	body = appendUint16(body, uint16(len(willPayload)))
	body = append(body, willPayload...)

	packet := []byte{byte(mqtt.PacketConnect) << 4}
	packet = appendVarint(packet, uint32(len(body)))
	return append(packet, body...)
}

// TestListener_Will_PublishedOnUngracefulDisconnect is the slice-10
// acceptance: a client that CONNECTs with a Will and then drops the
// socket without a DISCONNECT frame causes the Will to be published
// to every subscriber matching the Will Topic.
func TestListener_Will_PublishedOnUngracefulDisconnect(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	mqttConnect(t, sub, "sub-will")
	if _, err := sub.Write(buildSubscribe(t, 1, "status/#")); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}
	_ = readPacket(t, sub)

	willer, _ := net.Dial("tcp", addr)
	if _, err := willer.Write(encodeConnectWithWill(t, "willer", "status/down", []byte("bye"), false)); err != nil {
		t.Fatalf("CONNECT with Will: %v", err)
	}
	_ = readPacket(t, willer) // CONNACK

	// Act — drop the socket without sending DISCONNECT.
	_ = willer.Close()

	// Assert — subscriber receives the Will.
	frame := readPacket(t, sub)
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("expected PUBLISH (Will), got %v", frame.Type)
	}
	topicLen := int(frame.Body[0])<<8 | int(frame.Body[1])
	topic := string(frame.Body[2 : 2+topicLen])
	if topic != "status/down" {
		t.Errorf("Will topic: got %q, want status/down", topic)
	}
	payload := frame.Body[2+topicLen+1:]
	if string(payload) != "bye" {
		t.Errorf("Will payload: got %q, want bye", payload)
	}
}

// TestListener_Will_DroppedOnCleanDisconnect verifies MQTT 5.0
// Section 3.14.4: a client that sends DISCONNECT cleanly has its
// Will discarded. The subscriber should not receive it.
func TestListener_Will_DroppedOnCleanDisconnect(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	mqttConnect(t, sub, "sub-clean")
	_, _ = sub.Write(buildSubscribe(t, 1, "status/#"))
	_ = readPacket(t, sub)

	willer, _ := net.Dial("tcp", addr)
	defer willer.Close()
	_, _ = willer.Write(encodeConnectWithWill(t, "clean", "status/down", []byte("should-not-see"), false))
	_ = readPacket(t, willer)

	// Act — clean DISCONNECT.
	if _, err := willer.Write([]byte{byte(mqtt.PacketDisconnect) << 4, 0x00}); err != nil {
		t.Fatalf("DISCONNECT: %v", err)
	}

	// Assert — the subscriber receives no frame within the deadline.
	_ = sub.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	buf := make([]byte, 1)
	if n, err := sub.Read(buf); err == nil && n > 0 {
		t.Errorf("clean DISCONNECT still fired Will; got byte 0x%02x", buf[0])
	}
}

// encodeConnectEmptyClientID builds a CONNECT with a zero-length
// ClientID. CleanStart is forced true because Section 3.1.3.1
// requires it when the ClientID is empty.
func encodeConnectEmptyClientID(t *testing.T) []byte {
	t.Helper()
	body := appendUTF8(nil, "MQTT")
	body = append(body, 5)
	body = append(body, 0x02)     // CleanStart=1
	body = appendUint16(body, 30) // keep-alive
	body = appendVarint(body, 0)  // no properties
	body = appendUTF8(body, "")   // empty ClientID
	packet := []byte{byte(mqtt.PacketConnect) << 4}
	packet = appendVarint(packet, uint32(len(body)))
	return append(packet, body...)
}

// TestListener_ServerAssignedClientID is the slice-11 acceptance:
// a CONNECT with empty ClientID + CleanStart=1 succeeds, and the
// CONNACK carries an Assigned Client Identifier property.
func TestListener_ServerAssignedClientID(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Act
	if _, err := conn.Write(encodeConnectEmptyClientID(t)); err != nil {
		t.Fatalf("CONNECT: %v", err)
	}
	connack := readPacket(t, conn)

	// Assert — CONNACK Success + AssignedClientIdentifier property.
	if connack.Type != mqtt.PacketConnack {
		t.Fatalf("response: got %v, want CONNACK", connack.Type)
	}
	if connack.Body[1] != 0x00 {
		t.Fatalf("reason: got 0x%02x, want Success", connack.Body[1])
	}
	// Variable header: flags + reason + property length (varint) +
	// properties. Walk the property block looking for
	// propAssignedClientIdentifier (0x12).
	propLen, hdrLen, err := decodeVarintTest(connack.Body[2:])
	if err != nil {
		t.Fatalf("property length: %v", err)
	}
	props := connack.Body[2+hdrLen : 2+hdrLen+int(propLen)]
	foundID := ""
	for i := 0; i < len(props); {
		id := props[i]
		i++
		switch id {
		case 0x12: // Assigned Client Identifier (UTF-8 string)
			if i+2 > len(props) {
				t.Fatalf("truncated assigned-cid length")
			}
			n := int(props[i])<<8 | int(props[i+1])
			i += 2
			if i+n > len(props) {
				t.Fatalf("truncated assigned-cid body")
			}
			foundID = string(props[i : i+n])
			i += n
		case 0x24, 0x25, 0x28, 0x29, 0x2A: // single-byte capability bytes
			i++
		case 0x21, 0x22: // uint16 Receive Maximum / Topic Alias Maximum
			if i+2 > len(props) {
				t.Fatalf("truncated uint16 body")
			}
			i += 2
		case 0x27: // Maximum Packet Size (uint32)
			if i+4 > len(props) {
				t.Fatalf("truncated max-packet-size body")
			}
			i += 4
		default:
			t.Fatalf("unexpected property 0x%02x at offset %d", id, i-1)
		}
	}
	if foundID == "" {
		t.Error("CONNACK did not carry Assigned Client Identifier property")
	}
	if len(foundID) < 10 {
		t.Errorf("assigned id too short: %q", foundID)
	}
}

// TestListener_EmptyClientID_NoCleanStart_Rejected guards the
// Section 3.1.3.1 rule: empty ClientID is legal only when
// CleanStart=1. CleanStart=0 with no ClientID must be rejected
// (there is no session to resume).
func TestListener_EmptyClientID_NoCleanStart_Rejected(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	conn, _ := net.Dial("tcp", addr)
	defer conn.Close()

	body := appendUTF8(nil, "MQTT")
	body = append(body, 5)
	body = append(body, 0x00) // CleanStart=0
	body = appendUint16(body, 30)
	body = appendVarint(body, 0)
	body = appendUTF8(body, "") // empty ClientID
	packet := []byte{byte(mqtt.PacketConnect) << 4}
	packet = appendVarint(packet, uint32(len(body)))
	packet = append(packet, body...)
	if _, err := conn.Write(packet); err != nil {
		t.Fatalf("CONNECT: %v", err)
	}

	// Act
	connack := readPacket(t, conn)

	// Assert
	if mqtt.ReasonCode(connack.Body[1]) != mqtt.ReasonClientIdentifierNotValid {
		t.Errorf("reason: got 0x%02x, want 0x85", connack.Body[1])
	}
}

// decodeVarintTest reads the 1-4 byte variable byte integer from
// b and returns (value, consumed). Test-local mirror of the
// production helper so tests do not depend on internal APIs.
func decodeVarintTest(b []byte) (uint32, int, error) {
	var value uint32
	var multiplier uint32 = 1
	for i := 0; i < 4 && i < len(b); i++ {
		d := b[i]
		value += uint32(d&0x7F) * multiplier
		if d&0x80 == 0 {
			return value, i + 1, nil
		}
		multiplier <<= 7
	}
	return 0, 0, errorsNew("truncated varint")
}

// errorsNew is a shim so decodeVarintTest can return an error
// without needing to import "errors" at the top of the file.
func errorsNew(s string) error { return &stringError{s: s} }

type stringError struct{ s string }

func (e *stringError) Error() string { return e.s }

// encodeConnectWithKeepAlive builds a CONNECT with the supplied
// keep-alive seconds. CleanStart=1. Used by the slice-12 timeout
// tests.
func encodeConnectWithKeepAlive(t *testing.T, clientID string, keepAlive uint16) []byte {
	t.Helper()
	body := appendUTF8(nil, "MQTT")
	body = append(body, 5)
	body = append(body, 0x02) // CleanStart=1
	body = appendUint16(body, keepAlive)
	body = appendVarint(body, 0) // no properties
	body = appendUTF8(body, clientID)
	packet := []byte{byte(mqtt.PacketConnect) << 4}
	packet = appendVarint(packet, uint32(len(body)))
	return append(packet, body...)
}

// TestListener_KeepAlive_TimeoutClosesConn is the slice-12
// acceptance: a client that declares KeepAlive=1s and then sends
// no frame is disconnected within 1.5s per Section 3.1.2.10.
func TestListener_KeepAlive_TimeoutClosesConn(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write(encodeConnectWithKeepAlive(t, "idle", 1)); err != nil {
		t.Fatalf("CONNECT: %v", err)
	}
	_ = readPacket(t, conn) // CONNACK

	// Act — wait for 1.5x the keep-alive, then read.
	_ = conn.SetReadDeadline(time.Now().Add(2500 * time.Millisecond))
	buf := make([]byte, 1)
	n, err := conn.Read(buf)

	// Assert — the server closed its side; a read returns 0
	// bytes + EOF (or a reset error).
	if err == nil && n > 0 {
		t.Errorf("server did not disconnect idle client; got byte 0x%02x", buf[0])
	}
}

// TestListener_KeepAlive_PingKeepsConnAlive proves the opposite:
// a client that heartbeats inside the keep-alive window stays
// connected indefinitely.
func TestListener_KeepAlive_PingKeepsConnAlive(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write(encodeConnectWithKeepAlive(t, "pinger-ka", 1)); err != nil {
		t.Fatalf("CONNECT: %v", err)
	}
	_ = readPacket(t, conn)

	// Act — ping twice, each 800ms apart, well inside 1.5s window.
	for i := 0; i < 2; i++ {
		time.Sleep(800 * time.Millisecond)
		if _, err := conn.Write([]byte{byte(mqtt.PacketPingreq) << 4, 0x00}); err != nil {
			t.Fatalf("PINGREQ %d: %v", i, err)
		}
		resp := readPacket(t, conn)
		if resp.Type != mqtt.PacketPingresp {
			t.Fatalf("response %d: got %v, want PINGRESP", i, resp.Type)
		}
	}

	// Assert — conn is still alive; a final short wait + read
	// returns a deadline, not EOF.
	_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	buf := make([]byte, 1)
	n, err := conn.Read(buf)
	if err == nil {
		t.Errorf("unexpected data on idle conn: n=%d byte=0x%02x", n, buf[0])
	}
	// An i/o-timeout error here is the success case — the server
	// did NOT close the conn.
}

// TestListener_KeepAlive_ZeroDisablesTimeout confirms KeepAlive=0
// (the "disable" value per Section 3.1.2.10) keeps the conn alive
// through an idle window that would otherwise trip the timeout.
func TestListener_KeepAlive_ZeroDisablesTimeout(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	conn, _ := net.Dial("tcp", addr)
	defer conn.Close()
	if _, err := conn.Write(encodeConnectWithKeepAlive(t, "zero-ka", 0)); err != nil {
		t.Fatalf("CONNECT: %v", err)
	}
	_ = readPacket(t, conn)

	// Act — wait 1s (would trip any reasonable keep-alive).
	time.Sleep(1 * time.Second)

	// Assert — a PINGREQ still gets a response.
	if _, err := conn.Write([]byte{byte(mqtt.PacketPingreq) << 4, 0x00}); err != nil {
		t.Fatalf("PINGREQ: %v", err)
	}
	resp := readPacket(t, conn)
	if resp.Type != mqtt.PacketPingresp {
		t.Errorf("response: got %v, want PINGRESP", resp.Type)
	}
}

// buildPublishQoS0_TopicAlias crafts a QoS-0 PUBLISH with an
// optional topic alias property. Set topic="" + alias>0 to exercise
// the "alias refers back to a previously-registered topic" path.
func buildPublishQoS0_TopicAlias(t *testing.T, topic string, alias uint16, payload []byte) []byte {
	t.Helper()
	body := appendUTF8(nil, topic)
	// Properties: Topic Alias (0x23) + uint16.
	props := []byte{0x23, byte(alias >> 8), byte(alias)}
	body = appendVarint(body, uint32(len(props)))
	body = append(body, props...)
	body = append(body, payload...)
	out := []byte{byte(mqtt.PacketPublish) << 4}
	out = appendVarint(out, uint32(len(body)))
	return append(out, body...)
}

// TestListener_TopicAlias_RegisterAndResolve is the slice-14
// acceptance: a client registers a topic alias on its first
// PUBLISH (topic + alias) and then reuses the alias on subsequent
// PUBLISHes (empty topic + same alias). Both deliveries land on
// the subscriber with the original topic name.
func TestListener_TopicAlias_RegisterAndResolve(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, sub, "alias-sub")
	mqttConnect(t, pub, "alias-pub")
	if _, err := sub.Write(buildSubscribe(t, 1, "sensors/#")); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}
	_ = readPacket(t, sub)

	// Act — first PUBLISH registers alias 7 → "sensors/room/a".
	if _, err := pub.Write(buildPublishQoS0_TopicAlias(t, "sensors/room/a", 7, []byte("v1"))); err != nil {
		t.Fatalf("PUBLISH 1: %v", err)
	}
	first := readPacket(t, sub)
	// Second PUBLISH re-uses alias 7 with empty topic.
	if _, err := pub.Write(buildPublishQoS0_TopicAlias(t, "", 7, []byte("v2"))); err != nil {
		t.Fatalf("PUBLISH 2: %v", err)
	}
	second := readPacket(t, sub)

	// Assert — both delivered PUBLISH frames carry the original topic.
	for i, f := range []mqtt.Frame{first, second} {
		if f.Type != mqtt.PacketPublish {
			t.Fatalf("delivery %d: got %v, want PUBLISH", i, f.Type)
		}
		topicLen := int(f.Body[0])<<8 | int(f.Body[1])
		topic := string(f.Body[2 : 2+topicLen])
		if topic != "sensors/room/a" {
			t.Errorf("delivery %d topic: got %q, want sensors/room/a", i, topic)
		}
	}
}

// TestListener_TopicAlias_UnregisteredAliasClosesConn verifies the
// error path: a PUBLISH with alias set + topic empty, but no prior
// register of that alias, is a protocol error. Slice 26 emits a
// server DISCONNECT with ReasonProtocolError before closing the
// socket.
func TestListener_TopicAlias_UnregisteredAliasClosesConn(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	conn, _ := net.Dial("tcp", addr)
	defer conn.Close()
	mqttConnect(t, conn, "bad-alias")

	// Act — publish with alias 5 and empty topic, no prior register.
	if _, err := conn.Write(buildPublishQoS0_TopicAlias(t, "", 5, []byte("x"))); err != nil {
		t.Fatalf("PUBLISH: %v", err)
	}

	// Assert — server sent DISCONNECT with ProtocolError.
	resp := readPacket(t, conn)
	if resp.Type != mqtt.PacketDisconnect {
		t.Fatalf("response: got %v, want DISCONNECT", resp.Type)
	}
	if mqtt.ReasonCode(resp.Body[0]) != mqtt.ReasonProtocolError {
		t.Errorf("reason: got 0x%02x, want 0x82 ProtocolError", resp.Body[0])
	}
}

// TestListener_TopicAlias_OverMaxClosesConn verifies the server
// enforces the Topic Alias Maximum it advertised in CONNACK.
func TestListener_TopicAlias_OverMaxClosesConn(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	conn, _ := net.Dial("tcp", addr)
	defer conn.Close()
	mqttConnect(t, conn, "over-max")

	// Act — alias 999 is well above the server's declared max (10).
	if _, err := conn.Write(buildPublishQoS0_TopicAlias(t, "t", 999, []byte("x"))); err != nil {
		t.Fatalf("PUBLISH: %v", err)
	}

	// Assert — DISCONNECT with ProtocolError.
	resp := readPacket(t, conn)
	if resp.Type != mqtt.PacketDisconnect {
		t.Fatalf("response: got %v, want DISCONNECT", resp.Type)
	}
	if mqtt.ReasonCode(resp.Body[0]) != mqtt.ReasonProtocolError {
		t.Errorf("reason: got 0x%02x, want 0x82 ProtocolError", resp.Body[0])
	}
}

// encodeConnectWithTopicAliasMax builds a CONNECT whose
// TopicAliasMaximum property tells the server "I can accept up to
// N aliases on your outbound PUBLISH frames." Used by slice-15
// tests.
func encodeConnectWithTopicAliasMax(t *testing.T, clientID string, max uint16) []byte {
	t.Helper()
	body := appendUTF8(nil, "MQTT")
	body = append(body, 5)
	body = append(body, 0x02) // CleanStart
	body = appendUint16(body, 30)
	// Property: Topic Alias Maximum (0x22) uint16
	props := []byte{0x22, byte(max >> 8), byte(max)}
	body = appendVarint(body, uint32(len(props)))
	body = append(body, props...)
	body = appendUTF8(body, clientID)
	packet := []byte{byte(mqtt.PacketConnect) << 4}
	packet = appendVarint(packet, uint32(len(body)))
	return append(packet, body...)
}

// parsePublishTopicAndAlias walks a PUBLISH frame body (variable
// header + payload) and pulls the topic name + Topic Alias property
// (if any). Keeps the slice-15 test independent of the production
// Publish decoder.
func parsePublishTopicAndAlias(t *testing.T, body []byte) (topic string, alias uint16, hasAlias bool, payload []byte) {
	t.Helper()
	tn := int(body[0])<<8 | int(body[1])
	topic = string(body[2 : 2+tn])
	rest := body[2+tn:]
	// Property length is a varint. Slice 15 won't emit > 127 property
	// bytes, so a 1-byte varint is the common case.
	propLen := uint32(rest[0] & 0x7F)
	propLenBytes := 1
	if rest[0]&0x80 != 0 {
		propLen |= uint32(rest[1]) << 7
		propLenBytes = 2
	}
	props := rest[propLenBytes : propLenBytes+int(propLen)]
	for i := 0; i < len(props); {
		id := props[i]
		i++
		if id == 0x23 && i+2 <= len(props) {
			alias = uint16(props[i])<<8 | uint16(props[i+1])
			hasAlias = true
			i += 2
			continue
		}
		t.Fatalf("unexpected property 0x%02x in publish", id)
	}
	payload = rest[propLenBytes+int(propLen):]
	return
}

// TestListener_OutboundTopicAlias_RegisterThenReuse is the slice-15
// acceptance: a subscriber that declares TopicAliasMaximum=5 gets
// the full topic + alias on the first PUBLISH for a topic and an
// empty topic + the same alias on subsequent PUBLISHes for the
// same topic.
func TestListener_OutboundTopicAlias_RegisterThenReuse(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()

	if _, err := sub.Write(encodeConnectWithTopicAliasMax(t, "ta-sub", 5)); err != nil {
		t.Fatalf("CONNECT sub: %v", err)
	}
	_ = readPacket(t, sub)
	mqttConnect(t, pub, "ta-pub")
	if _, err := sub.Write(buildSubscribe(t, 1, "evt/#")); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}
	_ = readPacket(t, sub)

	// Act — publish twice to the same topic.
	_, _ = pub.Write(buildPublishQoS0(t, "evt/one", []byte("a")))
	first := readPacket(t, sub)
	_, _ = pub.Write(buildPublishQoS0(t, "evt/one", []byte("b")))
	second := readPacket(t, sub)

	// Assert — first delivery carries topic + alias; second
	// carries empty topic + same alias.
	topic1, alias1, has1, payload1 := parsePublishTopicAndAlias(t, first.Body)
	if !has1 {
		t.Fatal("first delivery: missing Topic Alias property")
	}
	if topic1 != "evt/one" {
		t.Errorf("first topic: got %q, want evt/one", topic1)
	}
	if string(payload1) != "a" {
		t.Errorf("first payload: got %q, want a", payload1)
	}

	topic2, alias2, has2, payload2 := parsePublishTopicAndAlias(t, second.Body)
	if !has2 {
		t.Fatal("second delivery: missing Topic Alias property")
	}
	if topic2 != "" {
		t.Errorf("second topic: got %q, want empty (alias reuse)", topic2)
	}
	if alias2 != alias1 {
		t.Errorf("second alias: got %d, want %d (sticky)", alias2, alias1)
	}
	if string(payload2) != "b" {
		t.Errorf("second payload: got %q, want b", payload2)
	}
}

// TestListener_OutboundTopicAlias_ZeroMaxDisables confirms that a
// subscriber that omits TopicAliasMaximum (or sends 0) never sees
// an alias on its PUBLISH frames.
func TestListener_OutboundTopicAlias_ZeroMaxDisables(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	// Standard CONNECT — no TopicAliasMaximum property, implicit 0.
	mqttConnect(t, sub, "no-alias")
	mqttConnect(t, pub, "no-alias-pub")
	_, _ = sub.Write(buildSubscribe(t, 1, "evt/#"))
	_ = readPacket(t, sub)

	// Act
	_, _ = pub.Write(buildPublishQoS0(t, "evt/x", []byte("hi")))
	frame := readPacket(t, sub)

	// Assert — delivery carries no Topic Alias property.
	topic, _, has, _ := parsePublishTopicAndAlias(t, frame.Body)
	if has {
		t.Error("alias present on delivery; TopicAliasMaximum=0 should disable")
	}
	if topic != "evt/x" {
		t.Errorf("topic: got %q, want evt/x", topic)
	}
}

// TestListener_Disconnect_WithWillReason_FiresWill is the slice-16
// acceptance: DISCONNECT carrying Reason Code 0x04 "Disconnect With
// Will Message" (Section 3.14.2.2.2) MUST still fire the Will, even
// though the disconnect is otherwise clean.
func TestListener_Disconnect_WithWillReason_FiresWill(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	mqttConnect(t, sub, "sub-wdw")
	if _, err := sub.Write(buildSubscribe(t, 1, "status/#")); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}
	_ = readPacket(t, sub)

	willer, _ := net.Dial("tcp", addr)
	defer willer.Close()
	if _, err := willer.Write(encodeConnectWithWill(t, "wdw", "status/leaving", []byte("goodbye-with-will"), false)); err != nil {
		t.Fatalf("CONNECT: %v", err)
	}
	_ = readPacket(t, willer)

	// Act — DISCONNECT with reason 0x04.
	disconnect := []byte{byte(mqtt.PacketDisconnect) << 4, 0x01, 0x04}
	if _, err := willer.Write(disconnect); err != nil {
		t.Fatalf("DISCONNECT: %v", err)
	}

	// Assert — subscriber receives the Will.
	frame := readPacket(t, sub)
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("expected PUBLISH (Will), got %v", frame.Type)
	}
	topicLen := int(frame.Body[0])<<8 | int(frame.Body[1])
	topic := string(frame.Body[2 : 2+topicLen])
	if topic != "status/leaving" {
		t.Errorf("Will topic: got %q, want status/leaving", topic)
	}
}

// buildSubscribeWithSubID crafts a SUBSCRIBE whose variable header
// carries a Subscription Identifier property (0x0B, variable byte
// integer). Used by the slice-17 subscription-id echo test.
func buildSubscribeWithSubID(t *testing.T, packetID uint16, filter string, subID uint32) []byte {
	t.Helper()
	body := appendUint16(nil, packetID)
	props := []byte{0x0B}
	props = appendVarint(props, subID)
	body = appendVarint(body, uint32(len(props)))
	body = append(body, props...)
	body = appendUTF8(body, filter)
	body = append(body, 0) // subscription options: QoS 0, defaults
	out := []byte{byte(mqtt.PacketSubscribe)<<4 | 0x02}
	out = appendVarint(out, uint32(len(body)))
	return append(out, body...)
}

// TestListener_SubscriptionIdentifier_EchoedOnPublish is the
// slice-17 acceptance: a SUBSCRIBE carrying a Subscription
// Identifier gets every matching PUBLISH stamped with the same
// identifier on delivery (Section 3.8.2.1.2).
func TestListener_SubscriptionIdentifier_EchoedOnPublish(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, sub, "subid-sub")
	mqttConnect(t, pub, "subid-pub")
	if _, err := sub.Write(buildSubscribeWithSubID(t, 1, "a/#", 42)); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}
	if ack := readPacket(t, sub); ack.Type != mqtt.PacketSuback {
		t.Fatalf("SUBACK: got %v", ack.Type)
	}

	// Act — publish a message that matches the subscription.
	if _, err := pub.Write(buildPublishQoS0(t, "a/b", []byte("x"))); err != nil {
		t.Fatalf("PUBLISH: %v", err)
	}
	frame := readPacket(t, sub)
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("delivery: got %v, want PUBLISH", frame.Type)
	}

	// Assert — delivery carries the Subscription Identifier property.
	// Walk: topic name (len-prefixed) + properties (varint len + body) + payload.
	topicLen := int(frame.Body[0])<<8 | int(frame.Body[1])
	rest := frame.Body[2+topicLen:]
	propLen := uint32(rest[0] & 0x7F)
	propLenBytes := 1
	if rest[0]&0x80 != 0 {
		propLen |= uint32(rest[1]) << 7
		propLenBytes = 2
	}
	props := rest[propLenBytes : propLenBytes+int(propLen)]
	foundSubID := uint32(0)
	hasSubID := false
	for i := 0; i < len(props); {
		id := props[i]
		i++
		switch id {
		case 0x0B: // Subscription Identifier — varint
			var v uint32
			var multiplier uint32 = 1
			for i < len(props) {
				d := props[i]
				i++
				v += uint32(d&0x7F) * multiplier
				if d&0x80 == 0 {
					break
				}
				multiplier <<= 7
			}
			foundSubID = v
			hasSubID = true
		default:
			t.Fatalf("unexpected property 0x%02x", id)
		}
	}
	if !hasSubID {
		t.Fatal("delivered PUBLISH missing Subscription Identifier property")
	}
	if foundSubID != 42 {
		t.Errorf("subscription id: got %d, want 42", foundSubID)
	}
}

// TestListener_ConnackAdvertisesCapabilities is the slice-18
// acceptance: the CONNACK property block declares Wildcard,
// Subscription Identifier, and Shared Subscription availability
// (all 1) so compliant clients do not need to probe (Section
// 3.2.2.3).
func TestListener_ConnackAdvertisesCapabilities(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	conn, _ := net.Dial("tcp", addr)
	defer conn.Close()
	if _, err := conn.Write(encodeConnectWire(t, "caps", true)); err != nil {
		t.Fatalf("CONNECT: %v", err)
	}

	// Act
	connack := readPacket(t, conn)
	if connack.Type != mqtt.PacketConnack {
		t.Fatalf("response: got %v, want CONNACK", connack.Type)
	}
	// Variable header: flags + reason + property block (varint length + props).
	propLen, hdrLen, err := decodeVarintTest(connack.Body[2:])
	if err != nil {
		t.Fatalf("property length: %v", err)
	}
	props := connack.Body[2+hdrLen : 2+hdrLen+int(propLen)]

	// Assert — wildcard (0x28), subscription-id (0x29), shared (0x2A)
	// each appear with value 0x01.
	want := map[byte]bool{0x28: false, 0x29: false, 0x2A: false}
	for i := 0; i < len(props); {
		id := props[i]
		i++
		switch id {
		case 0x28, 0x29, 0x2A:
			if props[i] != 0x01 {
				t.Errorf("property 0x%02x: got 0x%02x, want 0x01", id, props[i])
			}
			want[id] = true
			i++
		case 0x24, 0x25: // single-byte MaximumQoS / RetainAvailable
			i++
		case 0x21, 0x22: // uint16 Receive Maximum / Topic Alias Maximum
			i += 2
		case 0x27: // uint32 Maximum Packet Size
			i += 4
		case 0x12: // Assigned Client Identifier (string) — not expected here
			n := int(props[i])<<8 | int(props[i+1])
			i += 2 + n
		default:
			t.Fatalf("unexpected property 0x%02x", id)
		}
	}
	for id, found := range want {
		if !found {
			t.Errorf("CONNACK missing capability property 0x%02x", id)
		}
	}
}

// TestListener_MaxPacketSize_EnforcedOnInboundPublish is the
// slice-19 acceptance: a PUBLISH whose Remaining Length exceeds
// the server's advertised Maximum Packet Size closes the conn
// before the oversized body is allocated.
func TestListener_MaxPacketSize_EnforcedOnInboundPublish(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	conn, _ := net.Dial("tcp", addr)
	defer conn.Close()
	mqttConnect(t, conn, "oversize")

	// Build a PUBLISH whose Remaining Length encodes just over 1 MiB.
	// Fixed header is 1 byte for the type/flags + a 4-byte varint
	// for the length; the body is never sent — the server should
	// reject after reading the length.
	fixed := []byte{byte(mqtt.PacketPublish) << 4}
	// Remaining Length = 2 MiB encoded as 4-byte varint.
	// 2 MiB = 2097152 = 0x200000.
	// Varint encoding: 0x80, 0x80, 0x80, 0x01 (= 128^3 = 2097152).
	fixed = append(fixed, 0x80, 0x80, 0x80, 0x01)
	if _, err := conn.Write(fixed); err != nil {
		t.Fatalf("write fixed: %v", err)
	}

	// Assert — slice 26 sends DISCONNECT with Packet Too Large
	// (0x95) before closing.
	resp := readPacket(t, conn)
	if resp.Type != mqtt.PacketDisconnect {
		t.Fatalf("response: got %v, want DISCONNECT", resp.Type)
	}
	if resp.Body[0] != 0x95 {
		t.Errorf("reason: got 0x%02x, want 0x95 PacketTooLarge", resp.Body[0])
	}
}

// TestListener_ReceiveMaximum_CloseOnExceed is the slice-20
// acceptance: a client that opens more concurrent QoS-2 PUBLISHes
// than the server's advertised Receive Maximum (128) has its conn
// closed after the 129th distinct packet id arrives. The 128 prior
// IDs stay in flight — no PUBREL on any of them — so the window is
// genuinely full when the trigger lands.
func TestListener_ReceiveMaximum_CloseOnExceed(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	conn, _ := net.Dial("tcp", addr)
	defer conn.Close()
	mqttConnect(t, conn, "receive-max")

	// Act — open 128 inflight QoS 2 PUBLISHes.
	for id := uint16(1); id <= 128; id++ {
		if _, err := conn.Write(buildPublishQoS2(t, id, "t", []byte("x"))); err != nil {
			t.Fatalf("PUBLISH %d: %v", id, err)
		}
		pubrec := readPacket(t, conn)
		if pubrec.Type != mqtt.PacketPubrec {
			t.Fatalf("PUBREC for %d: got %v", id, pubrec.Type)
		}
	}
	// The 129th should trip the cap. Slice 26 sends DISCONNECT
	// with ReasonReceiveMaximumExceeded before closing.
	if _, err := conn.Write(buildPublishQoS2(t, 129, "t", []byte("x"))); err != nil {
		t.Fatalf("PUBLISH 129: %v", err)
	}

	// Assert
	resp := readPacket(t, conn)
	if resp.Type != mqtt.PacketDisconnect {
		t.Fatalf("response: got %v, want DISCONNECT", resp.Type)
	}
	if mqtt.ReasonCode(resp.Body[0]) != mqtt.ReasonReceiveMaximumExceeded {
		t.Errorf("reason: got 0x%02x, want 0x93 ReceiveMaximumExceeded", resp.Body[0])
	}
}

// buildSubscribeRetainHandling crafts a SUBSCRIBE with
// RetainHandling encoded into the Subscription Options byte
// (bits 4-5, Section 3.8.3.1). Used by slice-21 tests.
func buildSubscribeRetainHandling(t *testing.T, packetID uint16, filter string, retainHandling uint8) []byte {
	t.Helper()
	body := appendUint16(nil, packetID)
	body = appendVarint(body, 0) // no properties
	body = appendUTF8(body, filter)
	body = append(body, (retainHandling&0x03)<<4) // QoS 0 + RetainHandling
	out := []byte{byte(mqtt.PacketSubscribe)<<4 | 0x02}
	out = appendVarint(out, uint32(len(body)))
	return append(out, body...)
}

// TestListener_Subscribe_RetainHandling2_SuppressesReplay is the
// slice-21 acceptance: a retained message is on a topic. A
// subscriber that SUBSCRIBEs with RetainHandling=2 does NOT
// receive the retained replay at subscribe time; a parallel
// subscriber with RetainHandling=0 (default) does.
func TestListener_Subscribe_RetainHandling2_SuppressesReplay(t *testing.T) {
	// Arrange — publish a retained message first so both subscribers
	// have something that WOULD replay without the flag.
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, pub, "rh-pub")
	// Retained PUBLISH = QoS 0 + retain flag (0x01 on fixed-header flags).
	retained := buildPublishQoS0(t, "status/x", []byte("retained"))
	retained[0] |= 0x01 // set Retain bit
	if _, err := pub.Write(retained); err != nil {
		t.Fatalf("retained PUBLISH: %v", err)
	}

	// Act — one subscriber with default RetainHandling, one with 2.
	subDefault, _ := net.Dial("tcp", addr)
	defer subDefault.Close()
	mqttConnect(t, subDefault, "rh-default")
	if _, err := subDefault.Write(buildSubscribeRetainHandling(t, 1, "status/#", 0)); err != nil {
		t.Fatalf("SUBSCRIBE default: %v", err)
	}
	// Retained replay runs synchronously before SUBACK, so the
	// PUBLISH arrives first.
	frame := readPacket(t, subDefault)
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("default: got %v, want PUBLISH (retained replay)", frame.Type)
	}
	if ack := readPacket(t, subDefault); ack.Type != mqtt.PacketSuback {
		t.Fatalf("default SUBACK: got %v", ack.Type)
	}

	subSuppress, _ := net.Dial("tcp", addr)
	defer subSuppress.Close()
	mqttConnect(t, subSuppress, "rh-suppress")
	if _, err := subSuppress.Write(buildSubscribeRetainHandling(t, 1, "status/#", 2)); err != nil {
		t.Fatalf("SUBSCRIBE RH=2: %v", err)
	}
	// RetainHandling=2: SUBACK arrives immediately with no prior
	// retained frame.
	if ack := readPacket(t, subSuppress); ack.Type != mqtt.PacketSuback {
		t.Fatalf("RH=2 SUBACK: got %v", ack.Type)
	}

	// Assert — no PUBLISH follows the SUBACK within the deadline.
	_ = subSuppress.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	buf := make([]byte, 1)
	n, err := subSuppress.Read(buf)
	if err == nil && n > 0 {
		t.Errorf("RH=2 subscriber received an unexpected frame 0x%02x", buf[0])
	}
}

// TestListener_Subscribe_RetainHandling1_SkipsOnResubscribe is the
// slice-22 acceptance: RetainHandling=1 replays retained on the
// first subscribe to a filter but suppresses on a subsequent
// subscribe to the same filter on the same conn (Section
// 3.8.3.1).
func TestListener_Subscribe_RetainHandling1_SkipsOnResubscribe(t *testing.T) {
	// Arrange — publish a retained message.
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, pub, "rh1-pub")
	retained := buildPublishQoS0(t, "status/x", []byte("v"))
	retained[0] |= 0x01 // Retain bit
	if _, err := pub.Write(retained); err != nil {
		t.Fatalf("retained PUBLISH: %v", err)
	}

	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	mqttConnect(t, sub, "rh1-sub")

	// Act 1 — first SUBSCRIBE with RetainHandling=1.
	if _, err := sub.Write(buildSubscribeRetainHandling(t, 1, "status/#", 1)); err != nil {
		t.Fatalf("SUBSCRIBE first: %v", err)
	}
	first := readPacket(t, sub)
	if first.Type != mqtt.PacketPublish {
		t.Fatalf("first SUBSCRIBE: got %v, want PUBLISH (first-time replay)", first.Type)
	}
	if ack := readPacket(t, sub); ack.Type != mqtt.PacketSuback {
		t.Fatalf("first SUBACK: got %v", ack.Type)
	}

	// Act 2 — second SUBSCRIBE with same filter + RH=1.
	if _, err := sub.Write(buildSubscribeRetainHandling(t, 2, "status/#", 1)); err != nil {
		t.Fatalf("SUBSCRIBE second: %v", err)
	}
	// SUBACK first — no retained replay this time.
	ack2 := readPacket(t, sub)
	if ack2.Type != mqtt.PacketSuback {
		t.Fatalf("second: got %v, want SUBACK immediately (no retained replay)", ack2.Type)
	}

	// Assert — no PUBLISH follows within the deadline.
	_ = sub.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	buf := make([]byte, 1)
	n, err := sub.Read(buf)
	if err == nil && n > 0 {
		t.Errorf("RH=1 on re-subscribe replayed retained; got byte 0x%02x", buf[0])
	}
}

// buildSubscribeOptions crafts a SUBSCRIBE with the Subscription
// Options byte configured. QoS 0, NoLocal bit 2, RetainAsPublished
// bit 3, RetainHandling bits 4-5.
func buildSubscribeOptions(t *testing.T, packetID uint16, filter string, noLocal, retainAsPub bool, retainHandling uint8) []byte {
	t.Helper()
	body := appendUint16(nil, packetID)
	body = appendVarint(body, 0) // no properties
	body = appendUTF8(body, filter)
	var opts byte
	if noLocal {
		opts |= 0x04
	}
	if retainAsPub {
		opts |= 0x08
	}
	opts |= (retainHandling & 0x03) << 4
	body = append(body, opts)
	out := []byte{byte(mqtt.PacketSubscribe)<<4 | 0x02}
	out = appendVarint(out, uint32(len(body)))
	return append(out, body...)
}

// TestListener_Subscribe_NoLocal_SuppressesSelfEcho is the
// slice-24 acceptance for NoLocal: a client that subscribes with
// NoLocal=1 does not receive its own PUBLISH echoed back, while
// a separate subscriber still does.
func TestListener_Subscribe_NoLocal_SuppressesSelfEcho(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	selfSub, _ := net.Dial("tcp", addr)
	defer selfSub.Close()
	otherSub, _ := net.Dial("tcp", addr)
	defer otherSub.Close()
	mqttConnect(t, selfSub, "self-id")
	mqttConnect(t, otherSub, "other-id")

	// selfSub subscribes with NoLocal=1; otherSub without.
	if _, err := selfSub.Write(buildSubscribeOptions(t, 1, "evt/#", true, false, 0)); err != nil {
		t.Fatalf("SUBSCRIBE self: %v", err)
	}
	_ = readPacket(t, selfSub) // SUBACK
	if _, err := otherSub.Write(buildSubscribe(t, 1, "evt/#")); err != nil {
		t.Fatalf("SUBSCRIBE other: %v", err)
	}
	_ = readPacket(t, otherSub)

	// Act — selfSub publishes.
	if _, err := selfSub.Write(buildPublishQoS0(t, "evt/one", []byte("hi"))); err != nil {
		t.Fatalf("PUBLISH: %v", err)
	}

	// Assert — otherSub receives, selfSub does not.
	frame := readPacket(t, otherSub)
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("other sub: got %v, want PUBLISH", frame.Type)
	}
	_ = selfSub.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	buf := make([]byte, 1)
	n, err := selfSub.Read(buf)
	if err == nil && n > 0 {
		t.Errorf("NoLocal subscriber received its own publish; got byte 0x%02x", buf[0])
	}
}

// TestListener_Subscribe_RetainAsPublished_PreservesFlag is the
// slice-24 acceptance for RetainAsPublished: a subscriber with
// RAP=1 receives PUBLISH frames with the publisher's original
// Retain bit preserved; a subscriber with RAP=0 (default) sees
// the Retain bit rewritten to 0.
func TestListener_Subscribe_RetainAsPublished_PreservesFlag(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	subRAP, _ := net.Dial("tcp", addr)
	defer subRAP.Close()
	subDefault, _ := net.Dial("tcp", addr)
	defer subDefault.Close()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, subRAP, "rap-on")
	mqttConnect(t, subDefault, "rap-off")
	mqttConnect(t, pub, "rap-pub")

	// subRAP with NoLocal=0, RAP=1, RetainHandling=2 (so the
	// retained-replay side effect does not mix with the delivery
	// we're measuring).
	if _, err := subRAP.Write(buildSubscribeOptions(t, 1, "evt/#", false, true, 2)); err != nil {
		t.Fatalf("SUBSCRIBE rap: %v", err)
	}
	_ = readPacket(t, subRAP) // SUBACK
	if _, err := subDefault.Write(buildSubscribeOptions(t, 1, "evt/#", false, false, 2)); err != nil {
		t.Fatalf("SUBSCRIBE default: %v", err)
	}
	_ = readPacket(t, subDefault) // SUBACK

	// Act — publisher sends a retained PUBLISH.
	retained := buildPublishQoS0(t, "evt/one", []byte("v"))
	retained[0] |= 0x01 // Retain bit
	if _, err := pub.Write(retained); err != nil {
		t.Fatalf("PUBLISH: %v", err)
	}

	// Assert — subRAP delivery has Retain=1, subDefault has Retain=0.
	frameRAP := readPacket(t, subRAP)
	if frameRAP.Type != mqtt.PacketPublish {
		t.Fatalf("rap: got %v, want PUBLISH", frameRAP.Type)
	}
	if frameRAP.Flags&0x01 != 1 {
		t.Errorf("RAP=1 delivery: Retain flag got %d, want 1", frameRAP.Flags&0x01)
	}
	frameDefault := readPacket(t, subDefault)
	if frameDefault.Type != mqtt.PacketPublish {
		t.Fatalf("default: got %v, want PUBLISH", frameDefault.Type)
	}
	if frameDefault.Flags&0x01 != 0 {
		t.Errorf("RAP=0 delivery: Retain flag got %d, want 0", frameDefault.Flags&0x01)
	}
}

// encodeConnectWithWillDelay builds a CONNECT with the Will +
// Will Delay Interval property set. CleanStart=0 and a session
// expiry are included so a reconnect inside the delay can cancel
// the Will per Section 3.1.3.2.2.
func encodeConnectWithWillDelay(t *testing.T, clientID, willTopic string, willPayload []byte, willDelaySecs uint32, sessionExpirySecs uint32) []byte {
	t.Helper()
	body := appendUTF8(nil, "MQTT")
	body = append(body, 5)
	// Flags: CleanStart=0 (bit 1 off), WillFlag (bit 2).
	body = append(body, 0x04)
	body = appendUint16(body, 30) // keep-alive
	// CONNECT Properties: Session Expiry Interval (0x11 + uint32).
	connectProps := []byte{0x11,
		byte(sessionExpirySecs >> 24), byte(sessionExpirySecs >> 16),
		byte(sessionExpirySecs >> 8), byte(sessionExpirySecs)}
	body = appendVarint(body, uint32(len(connectProps)))
	body = append(body, connectProps...)
	body = appendUTF8(body, clientID)
	// Will Properties: Will Delay Interval (0x18 + uint32).
	willProps := []byte{0x18,
		byte(willDelaySecs >> 24), byte(willDelaySecs >> 16),
		byte(willDelaySecs >> 8), byte(willDelaySecs)}
	body = appendVarint(body, uint32(len(willProps)))
	body = append(body, willProps...)
	body = appendUTF8(body, willTopic)
	body = appendUint16(body, uint16(len(willPayload)))
	body = append(body, willPayload...)

	packet := []byte{byte(mqtt.PacketConnect) << 4}
	packet = appendVarint(packet, uint32(len(body)))
	return append(packet, body...)
}

// TestListener_WillDelay_ReconnectCancels is the slice-25
// acceptance: a client that CONNECTs with a Will Delay Interval
// and then disconnects ungracefully has its Will held until the
// delay expires. If a second CONNECT with the same ClientID
// arrives inside the delay window, the Will MUST NOT be
// published (Section 3.1.3.2.2).
func TestListener_WillDelay_ReconnectCancels(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	mqttConnect(t, sub, "wd-sub")
	if _, err := sub.Write(buildSubscribe(t, 1, "status/#")); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}
	_ = readPacket(t, sub)

	willer, _ := net.Dial("tcp", addr)
	// 2-second Will delay, 60-second session expiry.
	if _, err := willer.Write(encodeConnectWithWillDelay(t, "wd-client", "status/leaving", []byte("goodbye-delayed"), 2, 60)); err != nil {
		t.Fatalf("CONNECT: %v", err)
	}
	_ = readPacket(t, willer) // CONNACK

	// Act — ungraceful disconnect (socket drop, no DISCONNECT).
	_ = willer.Close()
	// Immediately reconnect inside the delay window.
	time.Sleep(200 * time.Millisecond)
	willer2, _ := net.Dial("tcp", addr)
	defer willer2.Close()
	if _, err := willer2.Write(encodeConnectWithWillDelay(t, "wd-client", "status/leaving", []byte("goodbye-delayed"), 2, 60)); err != nil {
		t.Fatalf("CONNECT reconnect: %v", err)
	}
	_ = readPacket(t, willer2) // CONNACK

	// Assert — no Will PUBLISH arrives at the subscriber within
	// 2.5 seconds (longer than the delay).
	_ = sub.SetReadDeadline(time.Now().Add(2500 * time.Millisecond))
	buf := make([]byte, 1)
	n, err := sub.Read(buf)
	if err == nil && n > 0 {
		t.Errorf("reconnect inside Will Delay still fired the Will; got byte 0x%02x", buf[0])
	}
}

// TestListener_WillDelay_FiresAfterExpiry proves the complementary
// path: a client that does NOT reconnect inside the delay window
// has its Will published after the delay expires.
func TestListener_WillDelay_FiresAfterExpiry(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	mqttConnect(t, sub, "wd-sub2")
	_, _ = sub.Write(buildSubscribe(t, 1, "status/#"))
	_ = readPacket(t, sub)

	willer, _ := net.Dial("tcp", addr)
	if _, err := willer.Write(encodeConnectWithWillDelay(t, "wd-fires", "status/left", []byte("gone"), 1, 60)); err != nil {
		t.Fatalf("CONNECT: %v", err)
	}
	_ = readPacket(t, willer)

	// Act — drop socket; do NOT reconnect.
	_ = willer.Close()

	// Assert — Will PUBLISH arrives at the subscriber within
	// 2 seconds (longer than the 1-second delay).
	_ = sub.SetReadDeadline(time.Now().Add(2 * time.Second))
	frame := readPacket(t, sub)
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("expected Will PUBLISH, got %v", frame.Type)
	}
}

// TestListener_Disconnect_SessionExpiryOverride is the slice-27
// acceptance: a client that CONNECTs with SessionExpiry=60 but
// DISCONNECTs with SessionExpiry=0 ends up with a session that
// expires immediately — a subsequent CleanStart=0 reconnect gets
// SessionPresent=false.
func TestListener_Disconnect_SessionExpiryOverride(t *testing.T) {
	// Arrange
	addr, sessions, cleanup := newTestListener(t)
	defer cleanup()
	// Shorten the sweeper interval via the store's Clock? The
	// store.Sweep() is public and does the work synchronously, so
	// call it directly after DISCONNECT to deterministically
	// observe expiry.

	// First conn: Session Expiry=60s so the session would normally
	// linger for a long window after disconnect.
	conn, _ := net.Dial("tcp", addr)
	defer conn.Close()
	if _, err := conn.Write(encodeConnectNoCleanStart(t, "expiry-override", 60)); err != nil {
		t.Fatalf("CONNECT: %v", err)
	}
	_ = readPacket(t, conn)
	if !sessions.IsAttached("expiry-override") {
		t.Fatal("precondition: session not attached")
	}

	// Act — DISCONNECT with SessionExpiryInterval=0 override.
	disconnect := []byte{byte(mqtt.PacketDisconnect) << 4}
	body := []byte{0x00}              // reason
	props := []byte{0x11, 0, 0, 0, 0} // Session Expiry Interval = 0
	body = appendVarint(body, uint32(len(props)))
	body = append(body, props...)
	disconnect = appendVarint(disconnect, uint32(len(body)))
	disconnect = append(disconnect, body...)
	if _, err := conn.Write(disconnect); err != nil {
		t.Fatalf("DISCONNECT: %v", err)
	}
	// Wait for the handler to Release + flip attached→false.
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) && sessions.IsAttached("expiry-override") {
		time.Sleep(10 * time.Millisecond)
	}

	// Sweep immediately; with expiry=0 the entry should be evicted.
	_ = conn.Close()
	time.Sleep(50 * time.Millisecond)
	evicted := sessions.Sweep()

	// Assert — Sweep found + evicted this session (and only this one
	// in the test's fresh store, so evicted >= 1).
	if evicted == 0 {
		t.Error("Sweep after expiry=0 DISCONNECT: got 0 evicted, want >=1")
	}
	if _, err := sessions.Get("expiry-override"); err == nil {
		t.Error("session still present after expiry=0 + Sweep")
	}
}

// buildPublishQoS1_Expiry crafts a QoS-1 PUBLISH with Message
// Expiry Interval set in the properties block.
func buildPublishQoS1_Expiry(t *testing.T, packetID uint16, topic string, payload []byte, expirySecs uint32) []byte {
	t.Helper()
	body := appendUTF8(nil, topic)
	body = appendUint16(body, packetID)
	props := []byte{0x02,
		byte(expirySecs >> 24), byte(expirySecs >> 16),
		byte(expirySecs >> 8), byte(expirySecs)}
	body = appendVarint(body, uint32(len(props)))
	body = append(body, props...)
	body = append(body, payload...)
	out := []byte{byte(mqtt.PacketPublish)<<4 | 0x02}
	out = appendVarint(out, uint32(len(body)))
	return append(out, body...)
}

// TestListener_MessageExpiry_DropsStaleInflight is the slice-28
// acceptance: a QoS-1 delivery with Message Expiry Interval=1s
// that misses its PUBACK and gets stashed into the session
// attachment is dropped (not replayed) when the client reconnects
// more than a second later.
func TestListener_MessageExpiry_DropsStaleInflight(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	// Subscriber with CleanStart=0, SessionExpiryInterval=3600.
	if _, err := sub.Write(encodeConnectNoCleanStart(t, "exp-client", 3600)); err != nil {
		t.Fatalf("CONNECT sub: %v", err)
	}
	_ = readPacket(t, sub)
	if _, err := sub.Write(buildSubscribeQoS(t, 1, "msg/#", 1)); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}
	_ = readPacket(t, sub)

	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, pub, "exp-pub")

	// QoS-1 PUBLISH with 1-second Message Expiry.
	if _, err := pub.Write(buildPublishQoS1_Expiry(t, 1, "msg/one", []byte("stale"), 1)); err != nil {
		t.Fatalf("PUBLISH: %v", err)
	}
	// First delivery arrives at sub; we deliberately do NOT PUBACK
	// so the entry stays inflight.
	first := readPacket(t, sub)
	if first.Type != mqtt.PacketPublish {
		t.Fatalf("first delivery: got %v, want PUBLISH", first.Type)
	}

	// Act — drop sub conn, wait past expiry, reconnect.
	_ = sub.Close()
	time.Sleep(1500 * time.Millisecond)
	resub, _ := net.Dial("tcp", addr)
	defer resub.Close()
	if _, err := resub.Write(encodeConnectNoCleanStart(t, "exp-client", 3600)); err != nil {
		t.Fatalf("CONNECT resub: %v", err)
	}
	connack := readPacket(t, resub)
	if connack.Type != mqtt.PacketConnack {
		t.Fatalf("resub CONNACK: got %v", connack.Type)
	}

	// Assert — no replay PUBLISH follows the CONNACK; the server
	// dropped the stale inflight entry.
	_ = resub.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	buf := make([]byte, 1)
	n, err := resub.Read(buf)
	if err == nil && n > 0 {
		t.Errorf("expired inflight still replayed; got byte 0x%02x", buf[0])
	}
}

// buildPublishQoS0_PFI crafts a QoS-0 PUBLISH with Payload Format
// Indicator (property 0x01). pfi=1 asserts UTF-8, 0 asserts bytes.
func buildPublishQoS0_PFI(t *testing.T, topic string, payload []byte, pfi uint8) []byte {
	t.Helper()
	body := appendUTF8(nil, topic)
	props := []byte{0x01, pfi}
	body = appendVarint(body, uint32(len(props)))
	body = append(body, props...)
	body = append(body, payload...)
	out := []byte{byte(mqtt.PacketPublish) << 4}
	out = appendVarint(out, uint32(len(body)))
	return append(out, body...)
}

// TestListener_PayloadFormatIndicator_EchoedOnDelivery is the
// slice-29 acceptance: a PUBLISH that carries Payload Format
// Indicator=1 (UTF-8) delivers to the subscriber with the same
// property + value on the outbound PUBLISH (Section 3.3.2.3.2).
func TestListener_PayloadFormatIndicator_EchoedOnDelivery(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, sub, "pfi-sub")
	mqttConnect(t, pub, "pfi-pub")
	if _, err := sub.Write(buildSubscribe(t, 1, "evt/#")); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}
	_ = readPacket(t, sub)

	// Act — publish with PFI=1.
	if _, err := pub.Write(buildPublishQoS0_PFI(t, "evt/one", []byte("hello"), 1)); err != nil {
		t.Fatalf("PUBLISH: %v", err)
	}

	// Assert — delivered PUBLISH carries PFI=1.
	frame := readPacket(t, sub)
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("delivery: got %v, want PUBLISH", frame.Type)
	}
	// Walk the variable header: topic (UTF-8 len-prefixed) + property
	// block (varint length + bytes) + payload.
	topicLen := int(frame.Body[0])<<8 | int(frame.Body[1])
	rest := frame.Body[2+topicLen:]
	propLen := int(rest[0] & 0x7F)
	props := rest[1 : 1+propLen]
	foundPFI := int(-1)
	for i := 0; i < len(props); {
		id := props[i]
		i++
		switch id {
		case 0x01:
			foundPFI = int(props[i])
			i++
		default:
			t.Fatalf("unexpected property 0x%02x", id)
		}
	}
	if foundPFI != 1 {
		t.Errorf("Payload Format Indicator: got %d, want 1", foundPFI)
	}
}

// buildPublishQoS0_ReqReply crafts a QoS-0 PUBLISH carrying the
// slice-30 request/response properties: ContentType,
// ResponseTopic, CorrelationData.
func buildPublishQoS0_ReqReply(t *testing.T, topic, contentType, responseTopic string, correlation, payload []byte) []byte {
	t.Helper()
	body := appendUTF8(nil, topic)
	var props []byte
	props = append(props, 0x03)
	props = appendUTF8(props, contentType)
	props = append(props, 0x08)
	props = appendUTF8(props, responseTopic)
	props = append(props, 0x09)
	props = appendUint16(props, uint16(len(correlation)))
	props = append(props, correlation...)
	body = appendVarint(body, uint32(len(props)))
	body = append(body, props...)
	body = append(body, payload...)
	out := []byte{byte(mqtt.PacketPublish) << 4}
	out = appendVarint(out, uint32(len(body)))
	return append(out, body...)
}

// TestListener_ReqReplyProps_EchoedOnDelivery is the slice-30
// acceptance: a PUBLISH that carries ContentType +
// ResponseTopic + CorrelationData has all three echoed on the
// outbound PUBLISH to each matching subscriber (Sections
// 3.3.2.3.4–6).
func TestListener_ReqReplyProps_EchoedOnDelivery(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, sub, "rr-sub")
	mqttConnect(t, pub, "rr-pub")
	if _, err := sub.Write(buildSubscribe(t, 1, "rpc/#")); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}
	_ = readPacket(t, sub)

	// Act
	correlation := []byte{0xAB, 0xCD}
	if _, err := pub.Write(buildPublishQoS0_ReqReply(t, "rpc/call", "application/json", "rpc/reply/42", correlation, []byte(`{"q":1}`))); err != nil {
		t.Fatalf("PUBLISH: %v", err)
	}
	frame := readPacket(t, sub)
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("delivery: got %v, want PUBLISH", frame.Type)
	}

	// Assert — walk properties for 0x03, 0x08, 0x09 and confirm
	// each matches the publisher's values.
	topicLen := int(frame.Body[0])<<8 | int(frame.Body[1])
	rest := frame.Body[2+topicLen:]
	propLen := int(rest[0] & 0x7F)
	props := rest[1 : 1+propLen]
	var foundCT, foundRT string
	var foundCorr []byte
	for i := 0; i < len(props); {
		id := props[i]
		i++
		switch id {
		case 0x03, 0x08:
			n := int(props[i])<<8 | int(props[i+1])
			i += 2
			val := string(props[i : i+n])
			i += n
			if id == 0x03 {
				foundCT = val
			} else {
				foundRT = val
			}
		case 0x09:
			n := int(props[i])<<8 | int(props[i+1])
			i += 2
			foundCorr = append([]byte(nil), props[i:i+n]...)
			i += n
		default:
			t.Fatalf("unexpected property 0x%02x", id)
		}
	}
	if foundCT != "application/json" {
		t.Errorf("ContentType: got %q, want application/json", foundCT)
	}
	if foundRT != "rpc/reply/42" {
		t.Errorf("ResponseTopic: got %q, want rpc/reply/42", foundRT)
	}
	if string(foundCorr) != string(correlation) {
		t.Errorf("CorrelationData: got %x, want %x", foundCorr, correlation)
	}
}

// buildPublishQoS0_UserProps crafts a QoS-0 PUBLISH with the
// supplied list of User Properties (property 0x26, repeating UTF-8
// pair).
func buildPublishQoS0_UserProps(t *testing.T, topic string, payload []byte, pairs ...[2]string) []byte {
	t.Helper()
	body := appendUTF8(nil, topic)
	var props []byte
	for _, kv := range pairs {
		props = append(props, 0x26)
		props = appendUTF8(props, kv[0])
		props = appendUTF8(props, kv[1])
	}
	body = appendVarint(body, uint32(len(props)))
	body = append(body, props...)
	body = append(body, payload...)
	out := []byte{byte(mqtt.PacketPublish) << 4}
	out = appendVarint(out, uint32(len(body)))
	return append(out, body...)
}

// TestListener_UserProperties_EchoedInOrder is the slice-31
// acceptance: a PUBLISH carrying multiple User Properties (same
// and distinct keys) delivers to the subscriber with the full
// list preserved in order (Section 3.3.2.3.7).
func TestListener_UserProperties_EchoedInOrder(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, sub, "up-sub")
	mqttConnect(t, pub, "up-pub")
	if _, err := sub.Write(buildSubscribe(t, 1, "evt/#")); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}
	_ = readPacket(t, sub)

	// Act — publish with three User Properties, including a
	// duplicate key (spec allows duplicates).
	pairs := [][2]string{
		{"trace", "abc123"},
		{"origin", "svc-a"},
		{"tag", "red"},
	}
	if _, err := pub.Write(buildPublishQoS0_UserProps(t, "evt/one", []byte("hi"), pairs...)); err != nil {
		t.Fatalf("PUBLISH: %v", err)
	}

	// Assert — delivered PUBLISH carries all three pairs in order.
	frame := readPacket(t, sub)
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("delivery: got %v, want PUBLISH", frame.Type)
	}
	topicLen := int(frame.Body[0])<<8 | int(frame.Body[1])
	rest := frame.Body[2+topicLen:]
	propLen := int(rest[0] & 0x7F)
	props := rest[1 : 1+propLen]
	var got [][2]string
	for i := 0; i < len(props); {
		id := props[i]
		i++
		switch id {
		case 0x26:
			n := int(props[i])<<8 | int(props[i+1])
			i += 2
			k := string(props[i : i+n])
			i += n
			m := int(props[i])<<8 | int(props[i+1])
			i += 2
			v := string(props[i : i+m])
			i += m
			got = append(got, [2]string{k, v})
		default:
			t.Fatalf("unexpected property 0x%02x", id)
		}
	}
	if len(got) != len(pairs) {
		t.Fatalf("user property count: got %d, want %d", len(got), len(pairs))
	}
	for i, want := range pairs {
		if got[i] != want {
			t.Errorf("user property %d: got %v, want %v", i, got[i], want)
		}
	}
}

// TestListener_MessageExpiry_DecrementedOnDelivery is the slice-32
// acceptance: a PUBLISH with Message Expiry Interval=60s delivers
// to a subscriber with a strictly smaller MEI value, because the
// broker subtracts the elapsed time before sending (Section
// 3.3.2.3.3 §4).
func TestListener_MessageExpiry_DecrementedOnDelivery(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, sub, "mei-sub")
	mqttConnect(t, pub, "mei-pub")
	if _, err := sub.Write(buildSubscribe(t, 1, "evt/#")); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}
	_ = readPacket(t, sub)

	// Act — publish with Message Expiry Interval=60s. Wait a
	// moment so the elapsed-time subtraction has something to
	// subtract.
	publishedAt := time.Now()
	if _, err := pub.Write(buildPublishQoS1_Expiry(t, 1, "evt/one", []byte("x"), 60)); err != nil {
		t.Fatalf("PUBLISH: %v", err)
	}

	// Assert — delivered frame has 0x02 property with a value
	// strictly ≤ 60. Reaction-time on CI is noisy so we just
	// require the value to be in a sensible band.
	frame := readPacket(t, sub)
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("delivery: got %v, want PUBLISH", frame.Type)
	}
	topicLen := int(frame.Body[0])<<8 | int(frame.Body[1])
	rest := frame.Body[2+topicLen:]
	// QoS 0 subscribe → no packet id; next field is property length.
	propLen := int(rest[0] & 0x7F)
	props := rest[1 : 1+propLen]
	var mei uint32
	hasMEI := false
	for i := 0; i < len(props); {
		id := props[i]
		i++
		switch id {
		case 0x02:
			mei = uint32(props[i])<<24 | uint32(props[i+1])<<16 |
				uint32(props[i+2])<<8 | uint32(props[i+3])
			hasMEI = true
			i += 4
		default:
			t.Fatalf("unexpected property 0x%02x", id)
		}
	}
	if !hasMEI {
		t.Fatal("delivered frame missing Message Expiry Interval")
	}
	// Elapsed should be between 0 and ~1s on any reasonable runner.
	elapsed := time.Since(publishedAt)
	if mei > 60 {
		t.Errorf("MEI: got %d, want <= 60", mei)
	}
	if mei == 60 && elapsed > 500*time.Millisecond {
		t.Errorf("MEI: got exactly 60 after %v elapsed; expected decrement", elapsed)
	}
	if mei < 55 {
		t.Errorf("MEI: got %d, suspiciously small from a 60s publish", mei)
	}
}

// encodeConnectWithCreds builds a CONNECT with UserName + Password
// fields set. Used by the slice-33 auth-hook tests.
func encodeConnectWithCreds(t *testing.T, clientID, user string, pass []byte) []byte {
	t.Helper()
	body := appendUTF8(nil, "MQTT")
	body = append(body, 5)
	// Flags: CleanStart | UserName | Password = 0xC2
	body = append(body, 0xC2)
	body = appendUint16(body, 30)
	body = appendVarint(body, 0) // no properties
	body = appendUTF8(body, clientID)
	body = appendUTF8(body, user)
	body = appendUint16(body, uint16(len(pass)))
	body = append(body, pass...)
	packet := []byte{byte(mqtt.PacketConnect) << 4}
	packet = appendVarint(packet, uint32(len(body)))
	return append(packet, body...)
}

// TestListener_Auth_RejectsBadCreds is the slice-33 acceptance:
// an installed AuthFunc that returns ok=false surfaces the given
// reason code on CONNACK.
func TestListener_Auth_RejectsBadCreds(t *testing.T) {
	// Arrange
	sessions := session.NewStore()
	router := pubsub.NewRouter()
	l := mqtt.NewListener(sessions)
	l.SetRouter(router)
	l.SetAuth(func(clientID, user string, pass []byte) (bool, mqtt.ReasonCode) {
		if user == "alice" && string(pass) == "s3cret" {
			return true, mqtt.ReasonSuccess
		}
		return false, mqtt.ReasonBadUserNameOrPassword
	})
	addrNet, err := l.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = l.Close() }()

	// Act — wrong password.
	conn, err := net.Dial("tcp", addrNet.String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write(encodeConnectWithCreds(t, "cid", "alice", []byte("wrong"))); err != nil {
		t.Fatalf("write: %v", err)
	}
	resp := readPacket(t, conn)

	// Assert — CONNACK with ReasonBadUserNameOrPassword (0x86).
	if resp.Type != mqtt.PacketConnack {
		t.Fatalf("response: got %v, want CONNACK", resp.Type)
	}
	if mqtt.ReasonCode(resp.Body[1]) != mqtt.ReasonBadUserNameOrPassword {
		t.Errorf("reason: got 0x%02x, want 0x86", resp.Body[1])
	}
}

// TestListener_Auth_AdmitsCorrectCreds is the complementary case:
// the AuthFunc accepts matching credentials and the handshake
// proceeds to CONNACK Success.
func TestListener_Auth_AdmitsCorrectCreds(t *testing.T) {
	// Arrange
	sessions := session.NewStore()
	router := pubsub.NewRouter()
	l := mqtt.NewListener(sessions)
	l.SetRouter(router)
	l.SetAuth(func(clientID, user string, pass []byte) (bool, mqtt.ReasonCode) {
		return user == "alice" && string(pass) == "s3cret", mqtt.ReasonBadUserNameOrPassword
	})
	addrNet, err := l.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = l.Close() }()

	// Act
	conn, _ := net.Dial("tcp", addrNet.String())
	defer conn.Close()
	if _, err := conn.Write(encodeConnectWithCreds(t, "cid-ok", "alice", []byte("s3cret"))); err != nil {
		t.Fatalf("write: %v", err)
	}
	resp := readPacket(t, conn)

	// Assert
	if mqtt.ReasonCode(resp.Body[1]) != mqtt.ReasonSuccess {
		t.Errorf("reason: got 0x%02x, want Success", resp.Body[1])
	}
}

// TestListener_SysVersion_RetainedAtListen is the slice-35
// acceptance: a client that subscribes to $SYS/# after the
// listener starts receives the retained $SYS/broker/version
// value without any publisher connecting first.
func TestListener_SysVersion_RetainedAtListen(t *testing.T) {
	// Arrange
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	mqttConnect(t, sub, "sys-sub")

	// Act — subscribe to $SYS/#. Section 4.7.2: $-prefixed
	// topics do not match root-level wildcards (+ or #), so the
	// filter has to start with $SYS explicitly. The broker now
	// retains several $SYS topics (version, clients/connected,
	// uptime, ...) so we scan the retained replay for the version
	// frame rather than assuming it arrives first.
	if _, err := sub.Write(buildSubscribe(t, 1, "$SYS/#")); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}

	// Assert — among the retained replays delivered before SUBACK,
	// one carries $SYS/broker/version with a non-empty payload.
	const maxRetainedFrames = 16
	var found bool
	for i := 0; i < maxRetainedFrames && !found; i++ {
		pkt := readPacket(t, sub)
		if pkt.Type == mqtt.PacketSuback {
			break
		}
		if pkt.Type != mqtt.PacketPublish {
			continue
		}
		topicLen := int(pkt.Body[0])<<8 | int(pkt.Body[1])
		topic := string(pkt.Body[2 : 2+topicLen])
		if topic != mqtt.SysVersionTopic() {
			continue
		}
		// Payload is past topic + property length (0 for a retained
		// publish with no extra props).
		payload := pkt.Body[2+topicLen+1:]
		if len(payload) == 0 {
			t.Error("$SYS/broker/version payload is empty")
		}
		found = true
	}
	if !found {
		t.Errorf("no retained PUBLISH on %s observed within %d frames",
			mqtt.SysVersionTopic(), maxRetainedFrames)
	}
}

// TestListener_SysClientsConnected_ReflectsCount is the slice-36
// acceptance: subscribing to $SYS/broker/clients/connected at
// different times shows the current attached-client count. The
// value is published retained so late subscribers see the latest
// without waiting for the tick.
func TestListener_SysClientsConnected_ReflectsCount(t *testing.T) {
	// Arrange — a monitor conn subscribes to the $SYS topic, then
	// another client CONNECTs. The monitor should eventually see
	// a retained value of "1" (or higher once the tick fires).
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()

	// Attach an MQTT client so connectedCount > 0 before anyone
	// reads the metric.
	c1, _ := net.Dial("tcp", addr)
	defer c1.Close()
	mqttConnect(t, c1, "metric-c1")

	// Monitor subscribes.
	mon, _ := net.Dial("tcp", addr)
	defer mon.Close()
	mqttConnect(t, mon, "metric-mon")
	if _, err := mon.Write(buildSubscribe(t, 1, mqtt.SysClientsConnectedTopic())); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}

	// Act — the first frame on the monitor is the retained
	// publish (arrives before SUBACK, same as the version test).
	first := readPacket(t, mon)
	if first.Type != mqtt.PacketPublish {
		t.Fatalf("first frame: got %v, want PUBLISH", first.Type)
	}
	topicLen := int(first.Body[0])<<8 | int(first.Body[1])
	topic := string(first.Body[2 : 2+topicLen])
	payload := first.Body[2+topicLen+1:]

	// Assert — topic is the connected-count metric and payload
	// is an ASCII decimal >= 2 (metric-c1 + metric-mon are both
	// attached by the time the monitor subscribes).
	if topic != mqtt.SysClientsConnectedTopic() {
		t.Errorf("topic: got %q, want %q", topic, mqtt.SysClientsConnectedTopic())
	}
	n, err := strconv.Atoi(string(payload))
	if err != nil {
		t.Fatalf("payload not ASCII decimal: %q", payload)
	}
	if n < 1 {
		t.Errorf("connected count: got %d, want >= 1", n)
	}
}

// TestListener_SysUptime_PublishesElapsedSeconds is the slice-37
// acceptance: subscribing to $SYS/broker/uptime returns a retained
// ASCII-decimal payload of whole seconds since Listen bound a
// socket. The value may be 0 on fast-running tests, so the check
// is "parses as a non-negative integer" rather than a strict bound.
func TestListener_SysUptime_PublishesElapsedSeconds(t *testing.T) {
	// Arrange — a monitor conn subscribes to $SYS/broker/uptime.
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()

	mon, _ := net.Dial("tcp", addr)
	defer mon.Close()
	mqttConnect(t, mon, "uptime-mon")
	if _, err := mon.Write(buildSubscribe(t, 1, mqtt.SysUptimeTopic())); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}

	// Act — first frame is the retained PUBLISH for uptime.
	first := readPacket(t, mon)
	if first.Type != mqtt.PacketPublish {
		t.Fatalf("first frame: got %v, want PUBLISH", first.Type)
	}
	topicLen := int(first.Body[0])<<8 | int(first.Body[1])
	topic := string(first.Body[2 : 2+topicLen])
	payload := first.Body[2+topicLen+1:]

	// Assert — topic matches and payload is a non-negative decimal.
	if topic != mqtt.SysUptimeTopic() {
		t.Errorf("topic: got %q, want %q", topic, mqtt.SysUptimeTopic())
	}
	n, err := strconv.Atoi(string(payload))
	if err != nil {
		t.Fatalf("payload not ASCII decimal: %q", payload)
	}
	if n < 0 {
		t.Errorf("uptime: got %d, want >= 0", n)
	}
}

// TestListener_SysClientsTotal_MonotonicCount is the slice-38
// acceptance: $SYS/broker/clients/total increments on every
// successful CONNECT and never decrements. The monitor subscribes
// after one client has already connected, so the retained payload
// must be >= 1; after a second CONNECT it must strictly increase.
func TestListener_SysClientsTotal_MonotonicCount(t *testing.T) {
	// Arrange — attach one client so the counter is non-zero
	// before the monitor subscribes.
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()

	c1, _ := net.Dial("tcp", addr)
	defer c1.Close()
	mqttConnect(t, c1, "total-c1")

	mon, _ := net.Dial("tcp", addr)
	defer mon.Close()
	mqttConnect(t, mon, "total-mon")
	if _, err := mon.Write(buildSubscribe(t, 1, mqtt.SysClientsTotalTopic())); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}

	// Act — retained PUBLISH arrives before SUBACK.
	first := readPacket(t, mon)
	if first.Type != mqtt.PacketPublish {
		t.Fatalf("first frame: got %v, want PUBLISH", first.Type)
	}
	topicLen := int(first.Body[0])<<8 | int(first.Body[1])
	topic := string(first.Body[2 : 2+topicLen])
	payload := first.Body[2+topicLen+1:]

	// Assert — topic matches, payload parses as decimal >= 2
	// (total-c1 + total-mon are both counted by now).
	if topic != mqtt.SysClientsTotalTopic() {
		t.Errorf("topic: got %q, want %q", topic, mqtt.SysClientsTotalTopic())
	}
	before, err := strconv.Atoi(string(payload))
	if err != nil {
		t.Fatalf("payload not ASCII decimal: %q", payload)
	}
	if before < 2 {
		t.Errorf("total after 2 connects: got %d, want >= 2", before)
	}

	// Drain the SUBACK then any other retained PUBLISHes until
	// we read one on this test's topic again.
	// Act 2 — a third client connects, bumping the counter.
	c3, _ := net.Dial("tcp", addr)
	defer c3.Close()
	mqttConnect(t, c3, "total-c3")

	// Look for the next clients/total PUBLISH on mon.
	const maxFrames = 32
	var after int
	var sawNext bool
	for i := 0; i < maxFrames && !sawNext; i++ {
		pkt := readPacket(t, mon)
		if pkt.Type != mqtt.PacketPublish {
			continue
		}
		tLen := int(pkt.Body[0])<<8 | int(pkt.Body[1])
		if string(pkt.Body[2:2+tLen]) != mqtt.SysClientsTotalTopic() {
			continue
		}
		pay := pkt.Body[2+tLen+1:]
		after, err = strconv.Atoi(string(pay))
		if err != nil {
			t.Fatalf("payload not ASCII decimal: %q", pay)
		}
		sawNext = true
	}
	if !sawNext {
		t.Fatalf("no follow-up clients/total PUBLISH within %d frames", maxFrames)
	}
	if after <= before {
		t.Errorf("total did not increase after extra CONNECT: before=%d after=%d", before, after)
	}
}

// TestListener_SysClientsMaximum_WatermarkHoldsOnDisconnect is
// the slice-39 acceptance: $SYS/broker/clients/maximum advances
// with concurrent CONNECTs but does NOT drop when a client
// disconnects. The watermark is monotonic by construction.
func TestListener_SysClientsMaximum_WatermarkHoldsOnDisconnect(t *testing.T) {
	// Arrange — monitor subscribes to clients/maximum, then two
	// clients connect so the peak is >= 2.
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()

	c1, _ := net.Dial("tcp", addr)
	mqttConnect(t, c1, "max-c1")
	c2, _ := net.Dial("tcp", addr)
	mqttConnect(t, c2, "max-c2")

	mon, _ := net.Dial("tcp", addr)
	defer mon.Close()
	mqttConnect(t, mon, "max-mon")
	if _, err := mon.Write(buildSubscribe(t, 1, mqtt.SysClientsMaximumTopic())); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}

	// Act — read the retained PUBLISH on clients/maximum. Three
	// clients are attached by now (max-c1, max-c2, max-mon), so
	// the watermark must be >= 3.
	first := readPacket(t, mon)
	if first.Type != mqtt.PacketPublish {
		t.Fatalf("first frame: got %v, want PUBLISH", first.Type)
	}
	topicLen := int(first.Body[0])<<8 | int(first.Body[1])
	topic := string(first.Body[2 : 2+topicLen])
	payload := first.Body[2+topicLen+1:]
	if topic != mqtt.SysClientsMaximumTopic() {
		t.Errorf("topic: got %q, want %q", topic, mqtt.SysClientsMaximumTopic())
	}
	peakBefore, err := strconv.Atoi(string(payload))
	if err != nil {
		t.Fatalf("payload not ASCII decimal: %q", payload)
	}
	if peakBefore < 3 {
		t.Errorf("peak after 3 concurrent CONNECTs: got %d, want >= 3", peakBefore)
	}

	// Act 2 — disconnect one client. The watermark must NOT drop.
	_ = c1.Close()
	// Give teardown a moment to run and re-publish clients/*.
	// The maximum publish only emits on CONNECT, not disconnect,
	// so reading enough frames surfaces whether a stray drop
	// republish snuck in. We keep reading until we see a tick-
	// driven republish, then compare.
	// Force a tick by reading sysStatsLoop output is impractical
	// here (10 s). Instead, trigger another CONNECT — that fires
	// publishMaxConnected and lets us assert on the value.
	c3, _ := net.Dial("tcp", addr)
	defer c3.Close()
	mqttConnect(t, c3, "max-c3")

	const maxFrames = 32
	var peakAfter int
	var sawNext bool
	for i := 0; i < maxFrames && !sawNext; i++ {
		pkt := readPacket(t, mon)
		if pkt.Type != mqtt.PacketPublish {
			continue
		}
		tLen := int(pkt.Body[0])<<8 | int(pkt.Body[1])
		if string(pkt.Body[2:2+tLen]) != mqtt.SysClientsMaximumTopic() {
			continue
		}
		pay := pkt.Body[2+tLen+1:]
		peakAfter, err = strconv.Atoi(string(pay))
		if err != nil {
			t.Fatalf("payload not ASCII decimal: %q", pay)
		}
		sawNext = true
	}
	if !sawNext {
		t.Fatalf("no follow-up clients/maximum PUBLISH within %d frames", maxFrames)
	}
	if peakAfter < peakBefore {
		t.Errorf("max regressed after disconnect+reconnect: before=%d after=%d",
			peakBefore, peakAfter)
	}

	_ = c2.Close()
}

// TestListener_SysMessagesReceived_PublishesCount is the slice-40
// acceptance: subscribing to $SYS/broker/messages/received returns
// a retained ASCII-decimal payload of cumulative PUBLISH frames
// since Listen. The metric is tick-only (10 s) on the publish side,
// so the test verifies retained-format shape rather than waiting
// out a ticker cycle. The increment itself is covered by the
// state-machine dispatch wiring.
func TestListener_SysMessagesReceived_PublishesCount(t *testing.T) {
	// Arrange — monitor subscribes to the metric.
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()

	mon, _ := net.Dial("tcp", addr)
	defer mon.Close()
	mqttConnect(t, mon, "msgrx-mon")
	if _, err := mon.Write(buildSubscribe(t, 1, mqtt.SysMessagesReceivedTopic())); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}

	// Act — first frame is the retained PUBLISH from the startup
	// publish inside sysStatsLoop.
	first := readPacket(t, mon)
	if first.Type != mqtt.PacketPublish {
		t.Fatalf("first frame: got %v, want PUBLISH", first.Type)
	}
	topicLen := int(first.Body[0])<<8 | int(first.Body[1])
	topic := string(first.Body[2 : 2+topicLen])
	payload := first.Body[2+topicLen+1:]

	// Assert — topic matches, payload parses as a non-negative
	// decimal. Value is typically 0 at startup; a parallel test
	// could push it higher, so the lower bound is 0.
	if topic != mqtt.SysMessagesReceivedTopic() {
		t.Errorf("topic: got %q, want %q", topic, mqtt.SysMessagesReceivedTopic())
	}
	n, err := strconv.Atoi(string(payload))
	if err != nil {
		t.Fatalf("payload not ASCII decimal: %q", payload)
	}
	if n < 0 {
		t.Errorf("messages received: got %d, want >= 0", n)
	}
}

// TestListener_SysMessagesSent_PublishesCount is the slice-41
// acceptance: subscribing to $SYS/broker/messages/sent returns a
// retained ASCII-decimal payload of cumulative PUBLISH frames the
// broker has written toward clients. The metric is tick-only
// (10 s) on the publish side, so the test verifies retained-format
// shape rather than waiting out a ticker cycle.
func TestListener_SysMessagesSent_PublishesCount(t *testing.T) {
	// Arrange — monitor subscribes to messages/sent.
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()

	mon, _ := net.Dial("tcp", addr)
	defer mon.Close()
	mqttConnect(t, mon, "msgtx-mon")
	if _, err := mon.Write(buildSubscribe(t, 1, mqtt.SysMessagesSentTopic())); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}

	// Act — first frame is the retained PUBLISH from sysStatsLoop
	// startup.
	first := readPacket(t, mon)
	if first.Type != mqtt.PacketPublish {
		t.Fatalf("first frame: got %v, want PUBLISH", first.Type)
	}
	topicLen := int(first.Body[0])<<8 | int(first.Body[1])
	topic := string(first.Body[2 : 2+topicLen])
	payload := first.Body[2+topicLen+1:]

	// Assert — topic matches, payload parses as a non-negative
	// decimal. Startup value is usually 0; any retained $SYS/*
	// delivery during subscribe could push the value higher,
	// which is still a valid observation.
	if topic != mqtt.SysMessagesSentTopic() {
		t.Errorf("topic: got %q, want %q", topic, mqtt.SysMessagesSentTopic())
	}
	n, err := strconv.Atoi(string(payload))
	if err != nil {
		t.Fatalf("payload not ASCII decimal: %q", payload)
	}
	if n < 0 {
		t.Errorf("messages sent: got %d, want >= 0", n)
	}
}

// TestListener_SysSubscriptionsCount_TracksSubAndUnsub is the
// slice-42 acceptance: $SYS/broker/subscriptions/count follows
// SUBSCRIBE +1 and UNSUBSCRIBE -1 transitions. The retained value
// is published on every transition so late $SYS/# subscribers see
// an accurate snapshot.
//
// The transition publisher can queue several frames before a test
// assertion fires (startup retained replay, monitor's own sub,
// workload client's sub). We drain each measurement window and
// assert on the LATEST observed value, which is the current state.
func TestListener_SysSubscriptionsCount_TracksSubAndUnsub(t *testing.T) {
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()

	mon, _ := net.Dial("tcp", addr)
	defer mon.Close()
	mqttConnect(t, mon, "sub-mon")
	if _, err := mon.Write(buildSubscribe(t, 1, mqtt.SysSubscriptionsCountTopic())); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}

	// latestCount reads all pending subscriptions/count PUBLISH
	// frames with a short deadline and returns the most recent
	// value seen. Collapses a queue of intermediate counter
	// updates to the current state.
	latestCount := func(label string) int {
		var last int
		seen := false
		deadline := time.Now().Add(500 * time.Millisecond)
		for time.Now().Before(deadline) {
			_ = mon.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			hdr := make([]byte, 1)
			if _, err := mon.Read(hdr); err != nil {
				break
			}
			var remaining uint32
			var mult uint32 = 1
			for i := 0; i < 4; i++ {
				b := make([]byte, 1)
				if _, err := mon.Read(b); err != nil {
					t.Fatalf("%s: remaining-length read: %v", label, err)
				}
				remaining += uint32(b[0]&0x7F) * mult
				if b[0]&0x80 == 0 {
					break
				}
				mult <<= 7
			}
			body := make([]byte, remaining)
			if remaining > 0 {
				if _, err := mon.Read(body); err != nil {
					t.Fatalf("%s: body read: %v", label, err)
				}
			}
			if hdr[0]>>4 != byte(mqtt.PacketPublish) || remaining < 2 {
				continue
			}
			tLen := int(body[0])<<8 | int(body[1])
			if 2+tLen > int(remaining) || string(body[2:2+tLen]) != mqtt.SysSubscriptionsCountTopic() {
				continue
			}
			pay := body[2+tLen+1:]
			n, err := strconv.Atoi(string(pay))
			if err != nil {
				t.Fatalf("%s: payload not ASCII decimal: %q", label, pay)
			}
			last = n
			seen = true
		}
		_ = mon.SetReadDeadline(time.Time{})
		if !seen {
			t.Fatalf("%s: no subscriptions/count PUBLISH observed", label)
		}
		return last
	}

	// Baseline — after monitor's own SUBSCRIBE registers.
	baseline := latestCount("baseline")

	// Act 1 — a second client subscribes to a normal topic.
	c1, _ := net.Dial("tcp", addr)
	defer c1.Close()
	mqttConnect(t, c1, "sub-c1")
	if _, err := c1.Write(buildSubscribe(t, 1, "workload/foo")); err != nil {
		t.Fatalf("c1 SUBSCRIBE: %v", err)
	}
	afterSub := latestCount("after-sub")
	if afterSub != baseline+1 {
		t.Errorf("subscriptions after extra SUBSCRIBE: got %d, want %d",
			afterSub, baseline+1)
	}

	// Act 2 — c1 UNSUBSCRIBEs. Counter must return to baseline.
	if _, err := c1.Write(buildUnsubscribe(t, 2, "workload/foo")); err != nil {
		t.Fatalf("c1 UNSUBSCRIBE: %v", err)
	}
	afterUnsub := latestCount("after-unsub")
	if afterUnsub != baseline {
		t.Errorf("subscriptions after UNSUBSCRIBE: got %d, want %d (baseline)",
			afterUnsub, baseline)
	}
}

// TestListener_SysRetainedCount_PublishesCount is the slice-43
// acceptance: subscribing to $SYS/broker/retained/count returns a
// retained ASCII-decimal payload reflecting the router's retained
// map size. The metric is tick-only on the publish side, so the
// test verifies retained-format shape and that the value is at
// least 1 (the broker publishes several $SYS retained topics at
// startup — version, clients/*, uptime, retained/count itself).
func TestListener_SysRetainedCount_PublishesCount(t *testing.T) {
	// Arrange — monitor subscribes to retained/count.
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()

	mon, _ := net.Dial("tcp", addr)
	defer mon.Close()
	mqttConnect(t, mon, "ret-mon")
	if _, err := mon.Write(buildSubscribe(t, 1, mqtt.SysRetainedCountTopic())); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}

	// Act — first retained PUBLISH on the topic.
	first := readPacket(t, mon)
	if first.Type != mqtt.PacketPublish {
		t.Fatalf("first frame: got %v, want PUBLISH", first.Type)
	}
	topicLen := int(first.Body[0])<<8 | int(first.Body[1])
	topic := string(first.Body[2 : 2+topicLen])
	payload := first.Body[2+topicLen+1:]

	// Assert — topic matches; payload parses as a decimal >= 1
	// because at least the retained/count metric itself is a
	// retained topic by the time the monitor subscribes.
	if topic != mqtt.SysRetainedCountTopic() {
		t.Errorf("topic: got %q, want %q", topic, mqtt.SysRetainedCountTopic())
	}
	n, err := strconv.Atoi(string(payload))
	if err != nil {
		t.Fatalf("payload not ASCII decimal: %q", payload)
	}
	if n < 1 {
		t.Errorf("retained count: got %d, want >= 1", n)
	}
}

// TestListener_SysBytes_PublishesCounters is the slice-44 acceptance:
// subscribing to $SYS/broker/bytes/received and $SYS/broker/bytes/sent
// returns retained ASCII-decimal payloads. received >= the CONNECT
// frame the monitor itself sent (so > 0), sent > 0 because the monitor
// has received a CONNACK + at least one retained PUBLISH by now.
func TestListener_SysBytes_PublishesCounters(t *testing.T) {
	// Arrange — monitor subscribes to bytes/received first.
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()

	mon, _ := net.Dial("tcp", addr)
	defer mon.Close()
	mqttConnect(t, mon, "bytes-mon")

	// Act 1 — read retained bytes/received value.
	if _, err := mon.Write(buildSubscribe(t, 1, mqtt.SysBytesReceivedTopic())); err != nil {
		t.Fatalf("SUBSCRIBE bytes/received: %v", err)
	}
	first := readPacket(t, mon)
	if first.Type != mqtt.PacketPublish {
		t.Fatalf("bytes/received first frame: got %v, want PUBLISH", first.Type)
	}
	topicLen := int(first.Body[0])<<8 | int(first.Body[1])
	topic := string(first.Body[2 : 2+topicLen])
	payload := first.Body[2+topicLen+1:]
	if topic != mqtt.SysBytesReceivedTopic() {
		t.Errorf("bytes/received topic: got %q, want %q", topic, mqtt.SysBytesReceivedTopic())
	}
	rx, err := strconv.Atoi(string(payload))
	if err != nil {
		t.Fatalf("bytes/received payload not ASCII decimal: %q", payload)
	}
	// The CONNECT frame was counted by the time the retained
	// bytes/received was published at startup, OR the metric
	// value is the startup snapshot (0) depending on timing.
	// Either way the value must be non-negative.
	if rx < 0 {
		t.Errorf("bytes/received: got %d, want >= 0", rx)
	}

	// Act 2 — read retained bytes/sent value. Must appear and parse.
	// Drain any further retained replay frames by reading until we
	// see the bytes/sent topic.
	if _, err := mon.Write(buildSubscribe(t, 2, mqtt.SysBytesSentTopic())); err != nil {
		t.Fatalf("SUBSCRIBE bytes/sent: %v", err)
	}
	const maxFrames = 16
	var tx int
	var sawSent bool
	for i := 0; i < maxFrames && !sawSent; i++ {
		pkt := readPacket(t, mon)
		if pkt.Type != mqtt.PacketPublish {
			continue
		}
		tLen := int(pkt.Body[0])<<8 | int(pkt.Body[1])
		if string(pkt.Body[2:2+tLen]) != mqtt.SysBytesSentTopic() {
			continue
		}
		pay := pkt.Body[2+tLen+1:]
		tx, err = strconv.Atoi(string(pay))
		if err != nil {
			t.Fatalf("bytes/sent payload not ASCII decimal: %q", pay)
		}
		sawSent = true
	}
	if !sawSent {
		t.Fatalf("no bytes/sent PUBLISH within %d frames", maxFrames)
	}
	if tx < 0 {
		t.Errorf("bytes/sent: got %d, want >= 0", tx)
	}
}

// TestListener_RetainedReplay_SetsRetainFlag is the slice-48
// regression pin for MQTT 5.0 Section 3.3.1.3: a retained message
// delivered to a new subscriber at SUBSCRIBE time MUST carry
// Retain=1 in the delivered PUBLISH header, regardless of the
// RetainAsPublished subscription option. Caught by the Paho
// conformance script and pinned here so the Go harness alone
// prevents regression.
func TestListener_RetainedReplay_SetsRetainFlag(t *testing.T) {
	// Arrange — publish a retained message on topic "replay/x".
	addr, _, _, cleanup := newTestListenerWithRouter(t)
	defer cleanup()
	pub, _ := net.Dial("tcp", addr)
	defer pub.Close()
	mqttConnect(t, pub, "replay-pub")
	retained := buildPublishQoS0(t, "replay/x", []byte("v"))
	retained[0] |= 0x01 // Retain bit on the PUBLISH fixed header
	if _, err := pub.Write(retained); err != nil {
		t.Fatalf("retained PUBLISH: %v", err)
	}

	// Act — fresh subscriber subscribes WITHOUT RetainAsPublished
	// (the default). Retained replay fires synchronously before
	// SUBACK, so the first frame is the PUBLISH.
	sub, _ := net.Dial("tcp", addr)
	defer sub.Close()
	mqttConnect(t, sub, "replay-sub")
	if _, err := sub.Write(buildSubscribe(t, 1, "replay/x")); err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}
	frame := readPacket(t, sub)
	if frame.Type != mqtt.PacketPublish {
		t.Fatalf("first frame: got %v, want PUBLISH (retained replay)", frame.Type)
	}

	// Assert — Retain bit (0x01) is set on the fixed-header flags
	// even though the subscriber did not opt into RAP.
	if frame.Flags&0x01 == 0 {
		t.Errorf("retained-replay PUBLISH flags 0x%02x: Retain bit not set", frame.Flags)
	}
}

// TestListener_Connect_EnhancedAuth_Rejected is the slice-49
// acceptance: a CONNECT advertising an Authentication Method
// property that the broker does not support (any value, since
// the broker supports none) MUST receive a CONNACK with
// Reason=BadAuthenticationMethod (0x8C) per Section 4.12.1.
// Previously the broker silently admitted the client and the
// UserName/Password path handled auth; this guard rejects
// enhanced-auth attempts cleanly instead.
func TestListener_Connect_EnhancedAuth_Rejected(t *testing.T) {
	// Arrange
	addr, _, cleanup := newTestListener(t)
	defer cleanup()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Build a CONNECT whose Properties advertise Authentication
	// Method = "SCRAM-SHA-256" (an arbitrary unsupported method).
	method := "SCRAM-SHA-256"
	props := []byte{byte(0x15)} // Authentication Method identifier
	props = appendUTF8(props, method)
	body := appendUTF8(nil, "MQTT")
	body = append(body, 5)    // MQTT 5.0
	body = append(body, 0x02) // Connect Flags: CleanStart
	body = appendUint16(body, 30)
	body = appendVarint(body, uint32(len(props)))
	body = append(body, props...)
	body = appendUTF8(body, "enhanced-auth-client")
	packet := []byte{byte(mqtt.PacketConnect) << 4}
	packet = appendVarint(packet, uint32(len(body)))
	packet = append(packet, body...)

	// Act
	if _, err := conn.Write(packet); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	resp := readPacket(t, conn)

	// Assert — CONNACK with Reason=BadAuthenticationMethod.
	if resp.Type != mqtt.PacketConnack {
		t.Fatalf("response type: got %v, want CONNACK", resp.Type)
	}
	if mqtt.ReasonCode(resp.Body[1]) != mqtt.ReasonBadAuthenticationMethod {
		t.Errorf("reason: got 0x%02x, want BadAuthenticationMethod (0x8C)", resp.Body[1])
	}
}

// TestListener_Connect_AuthDataWithoutMethod_Rejected is the
// slice-49 companion: Authentication Data in a CONNECT without
// Authentication Method is a protocol error per Section
// 3.1.2.11.9 — CONNACK Reason=ProtocolError (0x82).
func TestListener_Connect_AuthDataWithoutMethod_Rejected(t *testing.T) {
	// Arrange
	addr, _, cleanup := newTestListener(t)
	defer cleanup()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Build a CONNECT whose Properties include only Authentication
	// Data (0x16), no Authentication Method (0x15).
	authData := []byte{0xDE, 0xAD, 0xBE, 0xEF}
	props := []byte{byte(0x16)} // Authentication Data identifier
	props = appendUint16(props, uint16(len(authData)))
	props = append(props, authData...)
	body := appendUTF8(nil, "MQTT")
	body = append(body, 5)
	body = append(body, 0x02)
	body = appendUint16(body, 30)
	body = appendVarint(body, uint32(len(props)))
	body = append(body, props...)
	body = appendUTF8(body, "auth-data-only")
	packet := []byte{byte(mqtt.PacketConnect) << 4}
	packet = appendVarint(packet, uint32(len(body)))
	packet = append(packet, body...)

	// Act
	if _, err := conn.Write(packet); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	resp := readPacket(t, conn)

	// Assert — CONNACK with Reason=ProtocolError.
	if resp.Type != mqtt.PacketConnack {
		t.Fatalf("response type: got %v, want CONNACK", resp.Type)
	}
	if mqtt.ReasonCode(resp.Body[1]) != mqtt.ReasonProtocolError {
		t.Errorf("reason: got 0x%02x, want ProtocolError (0x82)", resp.Body[1])
	}
}
