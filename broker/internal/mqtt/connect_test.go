package mqtt

import (
	"bytes"
	"errors"
	"testing"
)

// uint16p, uint32p, uint8p, stringp are frontmatter for the
// optional-pointer property fields.
func uint16p(v uint16) *uint16 { return &v }
func uint32p(v uint32) *uint32 { return &v }
func uint8p(v uint8) *uint8    { return &v }
func stringp(v string) *string { return &v }

// TestDecodeConnect_MinimalPahoCompatible is the slice-1 acceptance
// test: a CONNECT packet shaped the way Eclipse Paho's MQTT 5.0
// client sends by default decodes into the expected Connect struct.
// Byte sequence is hand-built per Section 3.1 so the test is not
// coupled to another decoder being correct.
func TestDecodeConnect_MinimalPahoCompatible(t *testing.T) {
	// Arrange — variable header + payload for CONNECT with:
	//   Protocol Name "MQTT", Protocol Version 5
	//   Connect Flags: CleanStart=1
	//   Keep Alive: 60
	//   Properties: SessionExpiryInterval=3600, ReceiveMaximum=20
	//   ClientID: "c1"
	body := []byte{}
	body = encodeUTF8(body, "MQTT")
	body = append(body, byte(ProtocolVersion50))
	body = append(body, 0x02) // CleanStart flag
	body = encodeUint16(body, 60)
	// Properties
	props := []byte{propSessionExpiryInterval}
	props = encodeUint32(props, 3600)
	props = append(props, propReceiveMaximum)
	props = encodeUint16(props, 20)
	body = encodeVarint(body, uint32(len(props)))
	body = append(body, props...)
	// Payload
	body = encodeUTF8(body, "c1")

	// Act
	got, err := DecodeConnect(body)

	// Assert
	if err != nil {
		t.Fatalf("DecodeConnect: %v", err)
	}
	if got.ProtocolName != "MQTT" {
		t.Errorf("ProtocolName: got %q, want MQTT", got.ProtocolName)
	}
	if got.ProtocolVersion != ProtocolVersion50 {
		t.Errorf("ProtocolVersion: got %d, want 5", got.ProtocolVersion)
	}
	if !got.CleanStart {
		t.Error("CleanStart: got false, want true")
	}
	if got.KeepAlive != 60 {
		t.Errorf("KeepAlive: got %d, want 60", got.KeepAlive)
	}
	if got.ClientID != "c1" {
		t.Errorf("ClientID: got %q, want c1", got.ClientID)
	}
	if got.SessionExpiryInterval == nil || *got.SessionExpiryInterval != 3600 {
		t.Errorf("SessionExpiryInterval: got %v, want 3600", got.SessionExpiryInterval)
	}
	if got.ReceiveMaximum == nil || *got.ReceiveMaximum != 20 {
		t.Errorf("ReceiveMaximum: got %v, want 20", got.ReceiveMaximum)
	}
}

// TestDecodeConnect_WithUserNamePassword verifies the Username +
// Password payload fields decode when both flag bits are set. Many
// SASL-via-MQTT deployments rely on this path.
func TestDecodeConnect_WithUserNamePassword(t *testing.T) {
	// Arrange — Connect Flags: UserName=1, Password=1, CleanStart=1.
	body := []byte{}
	body = encodeUTF8(body, "MQTT")
	body = append(body, byte(ProtocolVersion50))
	body = append(body, 0xC2) // 0b11000010
	body = encodeUint16(body, 30)
	body = encodeVarint(body, 0) // no properties
	body = encodeUTF8(body, "cid")
	body = encodeUTF8(body, "alice")
	body = encodeBinary(body, []byte("s3cret"))

	// Act
	got, err := DecodeConnect(body)

	// Assert
	if err != nil {
		t.Fatalf("DecodeConnect: %v", err)
	}
	if !got.UserNameFlag || !got.PasswordFlag {
		t.Errorf("flags: got username=%v password=%v, want both true", got.UserNameFlag, got.PasswordFlag)
	}
	if got.UserName != "alice" {
		t.Errorf("UserName: got %q, want alice", got.UserName)
	}
	if !bytes.Equal(got.Password, []byte("s3cret")) {
		t.Errorf("Password: got %q, want s3cret", got.Password)
	}
}

// TestDecodeConnect_ReservedFlagBitRejected enforces Section
// 3.1.2.3's rule: bit 0 of the Connect Flags byte is reserved and
// MUST be 0, otherwise the packet is Malformed.
func TestDecodeConnect_ReservedFlagBitRejected(t *testing.T) {
	// Arrange — CleanStart + reserved bit both set.
	body := []byte{}
	body = encodeUTF8(body, "MQTT")
	body = append(body, byte(ProtocolVersion50))
	body = append(body, 0x03) // reserved bit on
	body = encodeUint16(body, 0)
	body = encodeVarint(body, 0)
	body = encodeUTF8(body, "c")

	// Act
	_, err := DecodeConnect(body)

	// Assert
	if !errors.Is(err, ErrMalformedPacket) {
		t.Errorf("got %v, want ErrMalformedPacket", err)
	}
}

// TestDecodeConnect_UnknownPropertyRejected proves the property
// loop refuses unrecognised identifiers — MQTT 5.0 Section 2.2.2
// treats these as Malformed Packet.
func TestDecodeConnect_UnknownPropertyRejected(t *testing.T) {
	// Arrange — property id 0x7E is not defined.
	body := []byte{}
	body = encodeUTF8(body, "MQTT")
	body = append(body, byte(ProtocolVersion50))
	body = append(body, 0x02)
	body = encodeUint16(body, 0)
	props := []byte{0x7E, 0x00, 0x01}
	body = encodeVarint(body, uint32(len(props)))
	body = append(body, props...)
	body = encodeUTF8(body, "c")

	// Act
	_, err := DecodeConnect(body)

	// Assert
	if !errors.Is(err, ErrMalformedPacket) {
		t.Errorf("got %v, want ErrMalformedPacket", err)
	}
}

// TestEncodeConnack_RoundTrip is the acceptance test for the
// response side: build a Connack carrying the shape a real broker
// returns to Paho, encode, and check the fixed-header + variable-
// header byte layout per Section 3.2.
func TestEncodeConnack_RoundTrip(t *testing.T) {
	// Arrange
	c := Connack{
		SessionPresent:           true,
		ReasonCode:               ReasonSuccess,
		SessionExpiryInterval:    uint32p(1800),
		ReceiveMaximum:           uint16p(10),
		MaximumQoS:               uint8p(1),
		RetainAvailable:          uint8p(1),
		AssignedClientIdentifier: stringp("auto-abc"),
	}

	// Act
	out := EncodeConnack(c)

	// Assert — fixed header: byte 0 = (CONNACK<<4) = 0x20.
	if out[0] != 0x20 {
		t.Fatalf("byte 0: got 0x%02x, want 0x20", out[0])
	}
	// Remaining Length is a Variable Byte Integer starting at byte 1.
	remaining, n, err := decodeVarint(out[1:])
	if err != nil {
		t.Fatalf("remaining length: %v", err)
	}
	if int(remaining) != len(out)-1-n {
		t.Errorf("remaining length: got %d, want %d (packet size - fixed header)", remaining, len(out)-1-n)
	}
	// Variable header: flags (byte 0), reason (byte 1).
	variable := out[1+n:]
	if variable[0] != 0x01 {
		t.Errorf("flags: got 0x%02x, want 0x01 (SessionPresent)", variable[0])
	}
	if ReasonCode(variable[1]) != ReasonSuccess {
		t.Errorf("reason: got 0x%02x, want 0x00", variable[1])
	}
	// Property Length (Variable Byte Integer) then properties.
	propLen, pn, err := decodeVarint(variable[2:])
	if err != nil {
		t.Fatalf("property length: %v", err)
	}
	if int(propLen) == 0 {
		t.Error("property length: got 0, want > 0 (Connack carried four props)")
	}
	// Full round-trip: the encoded property block must contain each
	// property identifier we set.
	propBody := variable[2+pn : 2+pn+int(propLen)]
	for _, want := range []byte{propSessionExpiryInterval, propReceiveMaximum, propMaximumQoS, propRetainAvailable, propAssignedClientIdentifier} {
		if !bytes.Contains(propBody, []byte{want}) {
			t.Errorf("property body missing identifier 0x%02x", want)
		}
	}
}

// TestEncodeConnack_FailureCarriesReason captures the usual CONNACK
// failure shape: SessionPresent=0 + a non-success reason + optional
// ReasonString for operator diagnostics.
func TestEncodeConnack_FailureCarriesReason(t *testing.T) {
	// Arrange
	c := Connack{
		ReasonCode:   ReasonUnsupportedProtocolVersion,
		ReasonString: stringp("expected MQTT 5.0, got 3.1.1"),
	}

	// Act
	out := EncodeConnack(c)

	// Assert
	// Byte 0 = CONNACK. Skip fixed header to get variable header.
	_, hdrLen, err := decodeVarint(out[1:])
	if err != nil {
		t.Fatalf("fixed header: %v", err)
	}
	variable := out[1+hdrLen:]
	if variable[0] != 0x00 {
		t.Errorf("flags: got 0x%02x, want 0 (no SessionPresent)", variable[0])
	}
	if ReasonCode(variable[1]) != ReasonUnsupportedProtocolVersion {
		t.Errorf("reason: got 0x%02x, want 0x84", variable[1])
	}
}
