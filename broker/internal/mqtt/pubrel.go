package mqtt

import "fmt"

// EncodePubrec serialises a PUBREC packet (Section 3.5) — the
// server's acknowledgement of a QoS 2 PUBLISH. Short-form (packet-
// id only) when the result is Success; otherwise carries a reason
// code + properties.
func EncodePubrec(packetID uint16, reason ReasonCode) []byte {
	variable := encodeUint16(nil, packetID)
	if reason == ReasonSuccess {
		out := []byte{byte(PacketPubrec) << 4}
		out = encodeVarint(out, uint32(len(variable)))
		return append(out, variable...)
	}
	variable = append(variable, byte(reason))
	variable = encodeVarint(variable, 0) // no properties
	out := []byte{byte(PacketPubrec) << 4}
	out = encodeVarint(out, uint32(len(variable)))
	return append(out, variable...)
}

// Pubrel carries an MQTT 5.0 PUBREL packet (Section 3.6). The
// fixed-header flags nibble MUST be 0x02; a non-zero reserved bit
// is Malformed per the spec.
type Pubrel struct {
	PacketIdentifier uint16
	ReasonCode       ReasonCode
}

// DecodePubrel parses the variable header + optional reason. b is
// exactly Remaining Length bytes.
func DecodePubrel(b []byte) (Pubrel, error) {
	id, n, err := decodeUint16(b)
	if err != nil {
		return Pubrel{}, fmt.Errorf("%w: pubrel packet id: %v", ErrMalformedPacket, err)
	}
	p := Pubrel{PacketIdentifier: id, ReasonCode: ReasonSuccess}
	b = b[n:]
	if len(b) == 0 {
		return p, nil
	}
	p.ReasonCode = ReasonCode(b[0])
	return p, nil
}

// EncodePubcomp serialises a PUBCOMP packet (Section 3.7) — the
// server's acknowledgement of PUBREL, closing the QoS 2 handshake.
// Short-form when the result is Success.
func EncodePubcomp(packetID uint16, reason ReasonCode) []byte {
	variable := encodeUint16(nil, packetID)
	if reason == ReasonSuccess {
		out := []byte{byte(PacketPubcomp) << 4}
		out = encodeVarint(out, uint32(len(variable)))
		return append(out, variable...)
	}
	variable = append(variable, byte(reason))
	variable = encodeVarint(variable, 0)
	out := []byte{byte(PacketPubcomp) << 4}
	out = encodeVarint(out, uint32(len(variable)))
	return append(out, variable...)
}
