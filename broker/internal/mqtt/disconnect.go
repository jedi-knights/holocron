package mqtt

import "fmt"

// Disconnect is the client-to-server DISCONNECT packet (Section
// 3.14). All fields are optional on the wire — a zero-byte body
// means Reason=Normal + no properties. Slice 16 surfaced just the
// Reason Code; slice 27 adds SessionExpiryInterval so a client
// can override its original CONNECT expiry at disconnect time
// (Section 3.14.2.2.2.3).
type Disconnect struct {
	ReasonCode            ReasonCode
	SessionExpiryInterval *uint32
}

// DecodeDisconnect parses a DISCONNECT body. Empty body is legal
// (short form) and decodes to Reason=Normal / 0x00. A single reason
// byte is also legal; the property block (if present) is walked for
// the few fields slice 27 materialises (Session Expiry Interval)
// and length-skipped for the rest.
func DecodeDisconnect(b []byte) (Disconnect, error) {
	if len(b) == 0 {
		return Disconnect{ReasonCode: ReasonNormalDisconnection}, nil
	}
	d := Disconnect{ReasonCode: ReasonCode(b[0])}
	b = b[1:]
	if len(b) == 0 {
		return d, nil
	}
	propLen, n, err := decodeVarint(b)
	if err != nil {
		return Disconnect{}, fmt.Errorf("%w: disconnect property length: %v", ErrMalformedPacket, err)
	}
	b = b[n:]
	if uint32(len(b)) < propLen {
		return Disconnect{}, fmt.Errorf("%w: disconnect properties short", ErrMalformedPacket)
	}
	propBody := b[:propLen]
	for len(propBody) > 0 {
		id := propBody[0]
		propBody = propBody[1:]
		switch id {
		case 0x11: // Session Expiry Interval — uint32
			if len(propBody) < 4 {
				return Disconnect{}, fmt.Errorf("%w: disconnect session expiry short", ErrMalformedPacket)
			}
			v := uint32(propBody[0])<<24 | uint32(propBody[1])<<16 |
				uint32(propBody[2])<<8 | uint32(propBody[3])
			d.SessionExpiryInterval = &v
			propBody = propBody[4:]
		default:
			// Length-skip everything else via the shared
			// publish-property walker.
			var dummy Publish
			if _, err := skipPublishProperty(id, &propBody, &dummy); err != nil {
				return Disconnect{}, fmt.Errorf("%w: disconnect property 0x%02x: %v", ErrMalformedPacket, id, err)
			}
		}
	}
	return d, nil
}

// EncodeDisconnect builds a server-initiated DISCONNECT frame
// carrying reason + (optional) reason string (Section 3.14.2.2).
// Short-form (no body) is used for Normal + no reason string; any
// other combination writes the full form so the client sees the
// code before the socket closes.
func EncodeDisconnect(reason ReasonCode, reasonString string) []byte {
	if reason == ReasonNormalDisconnection && reasonString == "" {
		return []byte{byte(PacketDisconnect) << 4, 0x00}
	}
	variable := []byte{byte(reason)}
	var propBody []byte
	if reasonString != "" {
		propBody = append(propBody, propReasonString)
		propBody = encodeUTF8(propBody, reasonString)
	}
	variable = encodeVarint(variable, uint32(len(propBody)))
	variable = append(variable, propBody...)
	out := []byte{byte(PacketDisconnect) << 4}
	out = encodeVarint(out, uint32(len(variable)))
	return append(out, variable...)
}
