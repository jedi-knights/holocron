package mqtt

import "fmt"

// Publish carries every field of an MQTT 5.0 PUBLISH packet
// (Section 3.3). Slice 3 handles QoS 0 only; later slices extend
// Properties (payload format, correlation data, topic alias, etc.).
type Publish struct {
	// Fixed-header flags (Section 3.3.1).
	DUP    bool
	QoS    uint8
	Retain bool

	// Variable header (Section 3.3.2).
	TopicName string
	// PacketIdentifier is only valid when QoS > 0 (Section
	// 3.3.2.2). The encode/decode pair enforces that.
	PacketIdentifier uint16

	// Payload (Section 3.3.3) — raw bytes, caller-owned.
	Payload []byte
}

// EncodePublish serialises p to a full PUBLISH packet including
// fixed header. Caller writes the returned bytes to the conn.
// Panics on invalid field combinations (QoS > 2) to loudly surface
// bugs; wire-level inputs come through DecodePublish's validator.
func EncodePublish(p Publish) []byte {
	if p.QoS > 2 {
		panic(fmt.Sprintf("mqtt: invalid QoS %d", p.QoS))
	}
	// Variable header: Topic Name + (Packet Identifier) + Property
	// Length + Payload.
	variable := encodeUTF8(nil, p.TopicName)
	if p.QoS > 0 {
		variable = encodeUint16(variable, p.PacketIdentifier)
	}
	variable = encodeVarint(variable, 0) // empty properties for slice 3
	variable = append(variable, p.Payload...)

	// Fixed header flags byte (Section 3.3.1): [DUP|QoS2|QoS1|Retain]
	// packed into the low nibble of byte 1.
	flags := byte(0)
	if p.DUP {
		flags |= 0x08
	}
	flags |= (p.QoS & 0x03) << 1
	if p.Retain {
		flags |= 0x01
	}

	out := make([]byte, 0, 1+4+len(variable))
	out = append(out, byte(PacketPublish)<<4|flags)
	out = encodeVarint(out, uint32(len(variable)))
	return append(out, variable...)
}

// DecodePublish parses the *variable header + payload* of a PUBLISH
// packet. flags is the low nibble of the fixed-header byte so the
// decoder can read DUP / QoS / Retain without a second parameter.
// b is exactly Remaining Length bytes.
func DecodePublish(flags byte, b []byte) (Publish, error) {
	p := Publish{
		DUP:    flags&0x08 != 0,
		QoS:    (flags >> 1) & 0x03,
		Retain: flags&0x01 != 0,
	}
	if p.QoS == 3 {
		return Publish{}, fmt.Errorf("%w: invalid QoS 3", ErrMalformedPacket)
	}
	topic, n, err := decodeUTF8(b)
	if err != nil {
		return Publish{}, fmt.Errorf("%w: topic name: %v", ErrMalformedPacket, err)
	}
	p.TopicName = topic
	b = b[n:]
	if p.QoS > 0 {
		id, n, err := decodeUint16(b)
		if err != nil {
			return Publish{}, fmt.Errorf("%w: packet id: %v", ErrMalformedPacket, err)
		}
		p.PacketIdentifier = id
		b = b[n:]
	}
	propLen, n, err := decodeVarint(b)
	if err != nil {
		return Publish{}, fmt.Errorf("%w: property length: %v", ErrMalformedPacket, err)
	}
	b = b[n:]
	if uint32(len(b)) < propLen {
		return Publish{}, fmt.Errorf("%w: properties body short", ErrMalformedPacket)
	}
	// Slice 3 does not materialise any publish-side property; the
	// decoder walks past the block to keep the alignment correct.
	b = b[propLen:]
	p.Payload = append([]byte(nil), b...)
	return p, nil
}
