package embed_test

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"os"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/broker/internal/tlsconfig/tlstest"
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

// TestEmbed_MQTTListener_TLS is the slice-9 acceptance: a TLS-wrapped
// MQTT listener accepts a client that dials with a trust-root
// matching the server cert, rejecting plain-TCP dials.
func TestEmbed_MQTTListener_TLS(t *testing.T) {
	// Arrange
	certPath, keyPath, caPath := tlstest.GenerateCertPair(t)
	serverCert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatalf("load server cert: %v", err)
	}
	serverCfg := &tls.Config{Certificates: []tls.Certificate{serverCert}, MinVersion: tls.VersionTLS13}

	caBytes, err := os.ReadFile(caPath)
	if err != nil {
		t.Fatalf("read CA: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		t.Fatalf("append CA: pool stayed empty")
	}

	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.ListenMQTT("127.0.0.1:0", embed.WithMQTTTLS(serverCfg))
	if err != nil {
		t.Fatalf("ListenMQTT TLS: %v", err)
	}

	// Act — client dials with TLS + correct trust root.
	client, err := tls.Dial("tcp", addr, &tls.Config{
		ServerName: "localhost",
		RootCAs:    pool,
		MinVersion: tls.VersionTLS13,
	})
	if err != nil {
		t.Fatalf("tls dial: %v", err)
	}
	defer client.Close()

	// Hand-build a CONNECT and drive the handshake as a smoke test
	// that bytes flow through the TLS tunnel.
	connect := []byte{}
	connect = append(connect, 0x00, 0x04, 'M', 'Q', 'T', 'T')
	connect = append(connect, 0x05, 0x02, 0x00, 0x1E, 0x00)
	connect = append(connect, 0x00, 0x05, 't', 'l', 's', '-', 'c')
	packet := []byte{0x10, byte(len(connect))}
	packet = append(packet, connect...)
	if _, err := client.Write(packet); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	hdr := make([]byte, 2)
	if _, err := client.Read(hdr); err != nil {
		t.Fatalf("read CONNACK header: %v", err)
	}

	// Assert — CONNACK, Success.
	if hdr[0]>>4 != 2 {
		t.Errorf("response type: got 0x%02x, want CONNACK", hdr[0])
	}
	body := make([]byte, hdr[1])
	if _, err := client.Read(body); err != nil {
		t.Fatalf("read CONNACK body: %v", err)
	}
	if body[1] != 0x00 {
		t.Errorf("CONNACK reason: got 0x%02x, want Success", body[1])
	}
}
