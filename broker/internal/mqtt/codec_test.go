package mqtt

import (
	"bytes"
	"errors"
	"testing"
)

// TestVarint_Roundtrip exercises the Variable Byte Integer boundary
// cases named in Section 1.5.5's table: single-byte, two-byte,
// three-byte, and four-byte encodings. These are the exact edges the
// MQTT 5.0 conformance tests care about.
func TestVarint_Roundtrip(t *testing.T) {
	tests := []struct {
		name  string
		value uint32
		want  []byte
	}{
		{"zero", 0, []byte{0x00}},
		{"one-byte-max", 127, []byte{0x7F}},
		{"two-byte-min", 128, []byte{0x80, 0x01}},
		{"two-byte-max", 16383, []byte{0xFF, 0x7F}},
		{"three-byte-min", 16384, []byte{0x80, 0x80, 0x01}},
		{"three-byte-max", 2097151, []byte{0xFF, 0xFF, 0x7F}},
		{"four-byte-min", 2097152, []byte{0x80, 0x80, 0x80, 0x01}},
		{"four-byte-max", MaxVariableByteInteger, []byte{0xFF, 0xFF, 0xFF, 0x7F}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Encode.
			got := encodeVarint(nil, tt.value)
			if !bytes.Equal(got, tt.want) {
				t.Errorf("encode %d: got %x, want %x", tt.value, got, tt.want)
			}
			// Decode.
			decoded, n, err := decodeVarint(tt.want)
			if err != nil {
				t.Fatalf("decode %x: %v", tt.want, err)
			}
			if decoded != tt.value {
				t.Errorf("decode value: got %d, want %d", decoded, tt.value)
			}
			if n != len(tt.want) {
				t.Errorf("decode consumed: got %d, want %d", n, len(tt.want))
			}
		})
	}
}

// TestVarint_OverflowRejected proves the 4-byte cap: a 5-byte
// continuation sequence must surface ErrVariableByteIntegerOverflow
// rather than returning a silently-truncated value.
func TestVarint_OverflowRejected(t *testing.T) {
	// Arrange — 5 continuation bytes, each with the high bit set.
	bad := []byte{0x80, 0x80, 0x80, 0x80, 0x01}

	// Act
	_, _, err := decodeVarint(bad)

	// Assert
	if !errors.Is(err, ErrVariableByteIntegerOverflow) {
		t.Errorf("decode overflow: got %v, want ErrVariableByteIntegerOverflow", err)
	}
}

// TestVarint_TruncatedRejected proves a continuation byte with no
// follower surfaces ErrMalformedPacket — not a silent zero.
func TestVarint_TruncatedRejected(t *testing.T) {
	// Arrange — single continuation byte, no terminator.
	bad := []byte{0x80}

	// Act
	_, _, err := decodeVarint(bad)

	// Assert
	if !errors.Is(err, ErrMalformedPacket) {
		t.Errorf("decode truncated: got %v, want ErrMalformedPacket", err)
	}
}

// TestUTF8_Roundtrip confirms UTF-8 Encoded String (Section 1.5.4)
// preserves non-ASCII content and rejects malformed bytes.
func TestUTF8_Roundtrip(t *testing.T) {
	// Arrange
	s := "hello/αβγ/mqtt"

	// Act — encode then decode.
	encoded := encodeUTF8(nil, s)
	got, n, err := decodeUTF8(encoded)

	// Assert
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got != s {
		t.Errorf("value: got %q, want %q", got, s)
	}
	if n != len(encoded) {
		t.Errorf("consumed: got %d, want %d", n, len(encoded))
	}
}

// TestUTF8_InvalidBytesRejected proves the decoder enforces UTF-8
// validity (Section 1.5.4 explicitly rejects malformed sequences).
func TestUTF8_InvalidBytesRejected(t *testing.T) {
	// Arrange — length prefix says 1 byte, body is a continuation
	// byte with no lead byte (invalid UTF-8).
	bad := []byte{0x00, 0x01, 0x80}

	// Act
	_, _, err := decodeUTF8(bad)

	// Assert
	if !errors.Is(err, ErrMalformedPacket) {
		t.Errorf("got %v, want ErrMalformedPacket", err)
	}
}

// TestBinary_Roundtrip covers the Binary Data primitive (Section
// 1.5.6). Unlike UTF-8 strings, binary data is not validated — any
// byte sequence is accepted.
func TestBinary_Roundtrip(t *testing.T) {
	// Arrange
	payload := []byte{0x00, 0xFF, 0x80, 0x7F}

	// Act
	encoded := encodeBinary(nil, payload)
	got, n, err := decodeBinary(encoded)

	// Assert
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Errorf("value: got %x, want %x", got, payload)
	}
	if n != len(encoded) {
		t.Errorf("consumed: got %d, want %d", n, len(encoded))
	}
	// Decoded slice is a copy — mutations must not alias the input.
	got[0] = 0x42
	if encoded[2] != 0x00 {
		t.Error("decodeBinary returned a slice aliasing the input")
	}
}
