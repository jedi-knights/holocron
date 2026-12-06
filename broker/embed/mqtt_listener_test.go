package embed_test

import (
	"net"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
)

// TestEmbed_MQTTListener_ConnectHandshake is the slice-6 acceptance:
// a real embed.Broker exposes an MQTT 5.0 listener on an operator-
// supplied address, accepts a CONNECT, and replies with CONNACK.
// This is the first end-to-end test that drives the slice-1..5 MQTT
// stack through the broker's public embed entry point rather than
// against broker/internal/mqtt directly.
func TestEmbed_MQTTListener_ConnectHandshake(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.ListenMQTT("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMQTT: %v", err)
	}

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Hand-build an MQTT 5.0 CONNECT: ProtocolName "MQTT", version 5,
	// CleanStart, keep-alive 30, no properties, ClientID "embed-c1".
	connect := []byte{}
	connect = append(connect, 0x00, 0x04, 'M', 'Q', 'T', 'T') // ProtocolName
	connect = append(connect, 0x05)                           // ProtocolVersion
	connect = append(connect, 0x02)                           // Flags: CleanStart
	connect = append(connect, 0x00, 0x1E)                     // KeepAlive=30
	connect = append(connect, 0x00)                           // Property Length=0
	connect = append(connect, 0x00, 0x08, 'e', 'm', 'b', 'e', 'd', '-', 'c', '1')
	packet := []byte{0x10, byte(len(connect))} // CONNECT=0x1, rem len
	packet = append(packet, connect...)

	if _, err := conn.Write(packet); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}

	// Act — read the CONNACK fixed header + body.
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	hdr := make([]byte, 2)
	if _, err := conn.Read(hdr); err != nil {
		t.Fatalf("read CONNACK header: %v", err)
	}
	remaining := int(hdr[1])
	body := make([]byte, remaining)
	if remaining > 0 {
		if _, err := conn.Read(body); err != nil {
			t.Fatalf("read CONNACK body: %v", err)
		}
	}

	// Assert — CONNACK type = 0x20, reason = 0x00 (Success).
	if hdr[0]>>4 != 2 {
		t.Errorf("response type: got 0x%02x, want CONNACK (0x20)", hdr[0])
	}
	if len(body) < 2 {
		t.Fatalf("CONNACK body short: %x", body)
	}
	if body[1] != 0x00 {
		t.Errorf("reason: got 0x%02x, want Success", body[1])
	}
}

// TestEmbed_MQTTListener_AlreadyStartedRejected guards the one-
// listener-per-broker invariant: a second ListenMQTT call returns
// an error instead of silently replacing the first listener.
func TestEmbed_MQTTListener_AlreadyStartedRejected(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	if _, err := b.ListenMQTT("127.0.0.1:0"); err != nil {
		t.Fatalf("first ListenMQTT: %v", err)
	}

	// Act
	_, err := b.ListenMQTT("127.0.0.1:0")

	// Assert
	if err == nil {
		t.Error("second ListenMQTT: got nil, want error")
	}
}
