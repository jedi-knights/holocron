package mqtt

import (
	"errors"
	"fmt"
	"io"
)

// Frame is the on-wire view of a control packet: the fixed-header
// byte 1 (packet type + flags) plus the Remaining Length bytes. The
// body is left opaque so frame-level decoders (DecodeConnect,
// DecodePublish, …) can consume it. The listener's handleConn loop
// reads one Frame at a time off a connection and dispatches by Type.
type Frame struct {
	Type  PacketType
	Flags byte
	Body  []byte
}

// ErrPacketTooLarge is returned by ReadFrameMax when the incoming
// packet's Remaining Length exceeds the caller-supplied cap. Maps
// to MQTT 5.0 Reason Code 0x95 "Packet too large" on DISCONNECT.
var ErrPacketTooLarge = errors.New("mqtt: packet too large")

// ReadFrame reads exactly one MQTT control packet from r and returns
// its decoded Frame. Returns io.EOF if the first byte read fails
// with EOF (clean disconnect); any other short-read is wrapped in
// ErrMalformedPacket. Maximum body size is MaxVariableByteInteger
// (~268 MiB) per Section 1.5.5 — callers that want a tighter cap
// use ReadFrameMax.
func ReadFrame(r io.Reader) (Frame, error) {
	return ReadFrameMax(r, 0)
}

// ReadFrameMax is ReadFrame with a caller-supplied cap on the
// variable-header + payload size. A frame whose Remaining Length
// exceeds max surfaces ErrPacketTooLarge *before* the body is
// allocated — essential for DoS-resilient listeners. max=0
// disables the cap.
func ReadFrameMax(r io.Reader, max uint32) (Frame, error) {
	// Fixed header byte 1: high nibble is the packet type, low
	// nibble is per-type flags.
	var header [1]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return Frame{}, err
	}
	f := Frame{
		Type:  PacketType(header[0] >> 4),
		Flags: header[0] & 0x0F,
	}

	// Remaining Length (Variable Byte Integer, Section 1.5.5). The
	// encoding uses 1 to 4 bytes with the high bit as a "continue"
	// marker. Read incrementally so we never pull more than needed.
	var remaining uint32
	var multiplier uint32 = 1
	for i := 0; i < 4; i++ {
		var b [1]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return Frame{}, fmt.Errorf("%w: truncated remaining length: %v", ErrMalformedPacket, err)
		}
		remaining += uint32(b[0]&0x7F) * multiplier
		if b[0]&0x80 == 0 {
			if i == 3 && b[0]&0x80 != 0 {
				return Frame{}, ErrVariableByteIntegerOverflow
			}
			break
		}
		if i == 3 {
			return Frame{}, ErrVariableByteIntegerOverflow
		}
		multiplier <<= 7
	}

	if max > 0 && remaining > max {
		return Frame{}, fmt.Errorf("%w: remaining=%d max=%d", ErrPacketTooLarge, remaining, max)
	}

	if remaining == 0 {
		return f, nil
	}
	body := make([]byte, remaining)
	if _, err := io.ReadFull(r, body); err != nil {
		return Frame{}, fmt.Errorf("%w: truncated body: %v", ErrMalformedPacket, err)
	}
	f.Body = body
	return f, nil
}
