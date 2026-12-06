package mqtt

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

// TestReadFrame_ConnectRoundTrip verifies that a CONNECT packet
// serialised the way EncodeConnack writes CONNACK (fixed header +
// variable-byte remaining length + body) can be read back in one
// call. Round-trips the full frame layer.
func TestReadFrame_ConnectRoundTrip(t *testing.T) {
	// Arrange — craft a full CONNECT packet by hand.
	body := []byte{}
	body = encodeUTF8(body, "MQTT")
	body = append(body, byte(ProtocolVersion50))
	body = append(body, 0x02) // CleanStart
	body = encodeUint16(body, 30)
	body = encodeVarint(body, 0) // no properties
	body = encodeUTF8(body, "cid")

	packet := []byte{byte(PacketConnect) << 4}
	packet = encodeVarint(packet, uint32(len(body)))
	packet = append(packet, body...)

	// Act
	f, err := ReadFrame(bytes.NewReader(packet))

	// Assert
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if f.Type != PacketConnect {
		t.Errorf("Type: got %v, want CONNECT", f.Type)
	}
	if !bytes.Equal(f.Body, body) {
		t.Errorf("Body mismatch: got %x, want %x", f.Body, body)
	}
	// Decoding the body round-trips through DecodeConnect too.
	c, err := DecodeConnect(f.Body)
	if err != nil {
		t.Fatalf("DecodeConnect: %v", err)
	}
	if c.ClientID != "cid" {
		t.Errorf("ClientID: got %q, want cid", c.ClientID)
	}
}

// TestReadFrame_PingreqEmptyBody covers the no-payload case: a
// PINGREQ is a single fixed-header byte followed by a zero remaining
// length (0x00).
func TestReadFrame_PingreqEmptyBody(t *testing.T) {
	// Arrange
	packet := []byte{byte(PacketPingreq) << 4, 0x00}

	// Act
	f, err := ReadFrame(bytes.NewReader(packet))

	// Assert
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if f.Type != PacketPingreq {
		t.Errorf("Type: got %v, want PINGREQ", f.Type)
	}
	if f.Body != nil {
		t.Errorf("Body: got %x, want nil", f.Body)
	}
}

// TestReadFrame_CleanEOF returns io.EOF unwrapped when the peer
// disconnects between frames — the listener loop uses this to detect
// a clean socket close distinct from a malformed packet.
func TestReadFrame_CleanEOF(t *testing.T) {
	// Arrange — empty reader.
	_, err := ReadFrame(bytes.NewReader(nil))

	// Assert
	if !errors.Is(err, io.EOF) {
		t.Errorf("got %v, want io.EOF", err)
	}
}

// TestReadFrame_TruncatedBodyMalformed covers the mid-frame drop
// case: a fixed header that promises N bytes but the stream ends
// early surfaces ErrMalformedPacket.
func TestReadFrame_TruncatedBodyMalformed(t *testing.T) {
	// Arrange — says 5 bytes of body, provides 2.
	packet := []byte{byte(PacketConnect) << 4, 0x05, 0x01, 0x02}

	// Act
	_, err := ReadFrame(bytes.NewReader(packet))

	// Assert
	if !errors.Is(err, ErrMalformedPacket) {
		t.Errorf("got %v, want ErrMalformedPacket", err)
	}
}
