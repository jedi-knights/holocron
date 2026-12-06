package mqtt

import "fmt"

// Puback carries an MQTT 5.0 PUBACK packet (Section 3.4). The server
// sends it in response to a QoS 1 PUBLISH; subscribers send it back
// after receiving a QoS 1 PUBLISH from the server.
//
// The wire shape is compact: packet id + (optional) reason code +
// (optional) properties. MQTT 5.0 Section 3.4.2.1 allows omitting
// everything after the packet id when the result is Success and
// there are no properties — the slice-4 encoder exercises that
// shortcut.
type Puback struct {
	PacketIdentifier uint16
	ReasonCode       ReasonCode
	ReasonString     *string
}

// EncodePuback serialises p to a full PUBACK packet including fixed
// header. Omits the reason-code + properties bytes when the result
// is Success and no ReasonString is set (Section 3.4.2.1's "Reason
// Code and Property Length can be omitted" shortcut).
func EncodePuback(p Puback) []byte {
	variable := encodeUint16(nil, p.PacketIdentifier)
	// Short form: Success + no reason string + no other props.
	if p.ReasonCode == ReasonSuccess && p.ReasonString == nil {
		out := []byte{byte(PacketPuback) << 4}
		out = encodeVarint(out, uint32(len(variable)))
		return append(out, variable...)
	}
	variable = append(variable, byte(p.ReasonCode))
	propBody := []byte{}
	if p.ReasonString != nil {
		propBody = append(propBody, propReasonString)
		propBody = encodeUTF8(propBody, *p.ReasonString)
	}
	variable = encodeVarint(variable, uint32(len(propBody)))
	variable = append(variable, propBody...)
	out := []byte{byte(PacketPuback) << 4}
	out = encodeVarint(out, uint32(len(variable)))
	return append(out, variable...)
}

// DecodePuback parses the variable header + (optional) reason +
// properties. b is exactly Remaining Length bytes.
func DecodePuback(b []byte) (Puback, error) {
	id, n, err := decodeUint16(b)
	if err != nil {
		return Puback{}, fmt.Errorf("%w: puback packet id: %v", ErrMalformedPacket, err)
	}
	p := Puback{PacketIdentifier: id, ReasonCode: ReasonSuccess}
	b = b[n:]
	// Short form (only packet id) is legal when the result is
	// Success with no properties.
	if len(b) == 0 {
		return p, nil
	}
	p.ReasonCode = ReasonCode(b[0])
	b = b[1:]
	if len(b) == 0 {
		return p, nil
	}
	propLen, n, err := decodeVarint(b)
	if err != nil {
		return Puback{}, fmt.Errorf("%w: puback property length: %v", ErrMalformedPacket, err)
	}
	b = b[n:]
	if uint32(len(b)) < propLen {
		return Puback{}, fmt.Errorf("%w: puback properties short", ErrMalformedPacket)
	}
	propBody := b[:propLen]
	for len(propBody) > 0 {
		pid, n, err := decodeVarint(propBody)
		if err != nil {
			return Puback{}, fmt.Errorf("%w: puback property id: %v", ErrMalformedPacket, err)
		}
		propBody = propBody[n:]
		switch byte(pid) {
		case propReasonString:
			s, n, err := decodeUTF8(propBody)
			if err != nil {
				return Puback{}, fmt.Errorf("%w: puback reason string: %v", ErrMalformedPacket, err)
			}
			p.ReasonString = &s
			propBody = propBody[n:]
		case propUserProperty:
			// Slice 4 does not materialise user properties on
			// PUBACK; walk past so alignment stays correct.
			_, n, err := decodeUTF8(propBody)
			if err != nil {
				return Puback{}, fmt.Errorf("%w: puback user prop key: %v", ErrMalformedPacket, err)
			}
			propBody = propBody[n:]
			_, n, err = decodeUTF8(propBody)
			if err != nil {
				return Puback{}, fmt.Errorf("%w: puback user prop value: %v", ErrMalformedPacket, err)
			}
			propBody = propBody[n:]
		default:
			return Puback{}, fmt.Errorf("%w: unknown puback property 0x%02x", ErrMalformedPacket, pid)
		}
	}
	return p, nil
}
