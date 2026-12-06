package mqtt

// Disconnect is the client-to-server DISCONNECT packet (Section
// 3.14). All fields are optional on the wire — a zero-byte body
// means Reason=Normal + no properties. Slice 16 surfaces just the
// Reason Code because that's the field that controls Will
// delivery on exit (Reason 0x04 "Disconnect With Will Message"
// preserves the Will; every other value drops it per Section
// 3.14.4).
type Disconnect struct {
	ReasonCode ReasonCode
}

// DecodeDisconnect parses a DISCONNECT body. Empty body is legal
// (short form) and decodes to Reason=Normal / 0x00. A single reason
// byte is also legal; property block beyond that is tolerated
// (slice 16 does not materialise any disconnect-side property).
func DecodeDisconnect(b []byte) (Disconnect, error) {
	if len(b) == 0 {
		return Disconnect{ReasonCode: ReasonNormalDisconnection}, nil
	}
	return Disconnect{ReasonCode: ReasonCode(b[0])}, nil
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
