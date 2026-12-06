package mqtt

import (
	"encoding/binary"
	"errors"
	"fmt"
	"unicode/utf8"
)

// MQTT 5.0 defines a handful of wire primitives (Section 1.5) that
// every control packet composes. This file centralises their
// encoders and decoders so frame-specific code (connect.go,
// publish.go, …) stays focused on packet layout, not byte counting.

// Errors surfaced by the primitive codecs. All wrap a short label so
// higher layers can correlate a protocol error to a specific field.
var (
	// ErrMalformedPacket is returned whenever the on-wire bytes do
	// not conform to the MQTT 5.0 encoding — missing fields, bad
	// lengths, non-UTF-8 strings, variable byte integer overflow.
	// Translated to ReasonMalformedPacket by the handler layer.
	ErrMalformedPacket = errors.New("mqtt: malformed packet")

	// ErrVariableByteIntegerOverflow is returned by decodeVarint when
	// the 4-byte cap (Section 1.5.5) is exceeded. A standalone
	// sentinel so tests can detect it precisely.
	ErrVariableByteIntegerOverflow = errors.New("mqtt: variable byte integer overflow")
)

// MaxVariableByteInteger is the largest value representable in the
// 4-byte variable-length integer encoding (Section 1.5.5):
// 128^4 - 1 = 268,435,455. Also the MQTT 5.0 cap on any single
// packet's Remaining Length.
const MaxVariableByteInteger = 268435455

// encodeVarint appends the MQTT 5.0 Variable Byte Integer encoding of
// v to dst. The encoding uses between 1 and 4 bytes depending on v's
// magnitude; the high bit of each byte signals "continue." Caller
// owns dst; the returned slice may share the same backing array.
// Panics if v is out of range so callers that compute lengths from
// trusted data get a loud error instead of a silent truncation.
func encodeVarint(dst []byte, v uint32) []byte {
	if v > MaxVariableByteInteger {
		panic(fmt.Sprintf("mqtt: variable byte integer out of range: %d", v))
	}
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

// decodeVarint reads a Variable Byte Integer from the head of b and
// returns the value, the number of bytes consumed, and an error.
// Returns ErrVariableByteIntegerOverflow if the encoding spans more
// than 4 bytes (Section 1.5.5); ErrMalformedPacket if b runs out
// before the terminator byte is seen.
func decodeVarint(b []byte) (value uint32, consumed int, err error) {
	var multiplier uint32 = 1
	for consumed < len(b) {
		digit := b[consumed]
		consumed++
		value += uint32(digit&0x7F) * multiplier
		if digit&0x80 == 0 {
			return value, consumed, nil
		}
		if consumed >= 4 {
			return 0, 0, ErrVariableByteIntegerOverflow
		}
		multiplier <<= 7
	}
	return 0, 0, fmt.Errorf("%w: truncated variable byte integer", ErrMalformedPacket)
}

// encodeUint16 appends a two-byte big-endian integer to dst
// (Section 1.5.2).
func encodeUint16(dst []byte, v uint16) []byte {
	return binary.BigEndian.AppendUint16(dst, v)
}

// decodeUint16 reads a two-byte big-endian integer from the head of b.
func decodeUint16(b []byte) (uint16, int, error) {
	if len(b) < 2 {
		return 0, 0, fmt.Errorf("%w: short uint16", ErrMalformedPacket)
	}
	return binary.BigEndian.Uint16(b[:2]), 2, nil
}

// encodeUint32 appends a four-byte big-endian integer to dst
// (Section 1.5.3).
func encodeUint32(dst []byte, v uint32) []byte {
	return binary.BigEndian.AppendUint32(dst, v)
}

// decodeUint32 reads a four-byte big-endian integer from the head of b.
func decodeUint32(b []byte) (uint32, int, error) {
	if len(b) < 4 {
		return 0, 0, fmt.Errorf("%w: short uint32", ErrMalformedPacket)
	}
	return binary.BigEndian.Uint32(b[:4]), 4, nil
}

// encodeUTF8 appends an MQTT 5.0 UTF-8 Encoded String (Section 1.5.4):
// two-byte big-endian length prefix followed by the UTF-8 bytes. Panics
// if s exceeds 65535 bytes — the caller is expected to validate size
// before composing a frame.
func encodeUTF8(dst []byte, s string) []byte {
	if len(s) > 0xFFFF {
		panic(fmt.Sprintf("mqtt: UTF-8 string too long: %d bytes", len(s)))
	}
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(s)))
	return append(dst, s...)
}

// decodeUTF8 reads a UTF-8 Encoded String from the head of b and
// validates that the bytes are well-formed UTF-8 (Section 1.5.4
// explicitly rejects malformed sequences). Returns the string, the
// number of bytes consumed, and an error.
func decodeUTF8(b []byte) (string, int, error) {
	n, consumed, err := decodeUint16(b)
	if err != nil {
		return "", 0, fmt.Errorf("%w: utf8 length", ErrMalformedPacket)
	}
	if len(b) < consumed+int(n) {
		return "", 0, fmt.Errorf("%w: utf8 body short", ErrMalformedPacket)
	}
	body := b[consumed : consumed+int(n)]
	if !utf8.Valid(body) {
		return "", 0, fmt.Errorf("%w: invalid utf8", ErrMalformedPacket)
	}
	return string(body), consumed + int(n), nil
}

// encodeBinary appends Binary Data (Section 1.5.6): same shape as
// UTF-8 Encoded String but without the UTF-8 validation.
func encodeBinary(dst []byte, b []byte) []byte {
	if len(b) > 0xFFFF {
		panic(fmt.Sprintf("mqtt: binary data too long: %d bytes", len(b)))
	}
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(b)))
	return append(dst, b...)
}

// decodeBinary reads Binary Data from the head of b. Returns a copy
// of the payload (owned by the caller) + the number of bytes consumed.
func decodeBinary(b []byte) ([]byte, int, error) {
	n, consumed, err := decodeUint16(b)
	if err != nil {
		return nil, 0, fmt.Errorf("%w: binary length", ErrMalformedPacket)
	}
	if len(b) < consumed+int(n) {
		return nil, 0, fmt.Errorf("%w: binary body short", ErrMalformedPacket)
	}
	out := make([]byte, n)
	copy(out, b[consumed:consumed+int(n)])
	return out, consumed + int(n), nil
}
