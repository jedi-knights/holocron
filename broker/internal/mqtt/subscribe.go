package mqtt

import "fmt"

// Subscription is one filter + options entry inside a SUBSCRIBE
// packet (Section 3.8.3.1).
type Subscription struct {
	Filter string

	// QoS is the maximum QoS the server may deliver on this
	// subscription (low 2 bits of the Subscription Options byte).
	QoS uint8

	// NoLocal, when true, suppresses delivery of a message back to
	// the same client that published it (bit 2).
	NoLocal bool

	// RetainAsPublished, when true, forwards the retain flag the
	// publisher set; false (default) rewrites to 0 on delivery
	// (bit 3).
	RetainAsPublished bool

	// RetainHandling controls the retained-message replay behavior
	// on Subscribe (bits 4-5): 0 send, 1 send-if-new, 2 suppress.
	RetainHandling uint8
}

// Subscribe carries every field of an MQTT 5.0 SUBSCRIBE packet
// (Section 3.8).
type Subscribe struct {
	PacketIdentifier uint16
	// SubscriptionIdentifier is an optional property attached to
	// deliveries so the client can correlate inbound PUBLISH frames
	// to the subscription that caused them.
	SubscriptionIdentifier *uint32
	Filters                []Subscription
}

// DecodeSubscribe parses the variable header + payload of a
// SUBSCRIBE packet. The caller has already checked the fixed-header
// reserved bits (must be 0x02 per Section 3.8.1) and peeled off the
// Remaining Length.
func DecodeSubscribe(b []byte) (Subscribe, error) {
	var s Subscribe
	id, n, err := decodeUint16(b)
	if err != nil {
		return Subscribe{}, fmt.Errorf("%w: packet id: %v", ErrMalformedPacket, err)
	}
	s.PacketIdentifier = id
	b = b[n:]
	propLen, n, err := decodeVarint(b)
	if err != nil {
		return Subscribe{}, fmt.Errorf("%w: property length: %v", ErrMalformedPacket, err)
	}
	b = b[n:]
	if uint32(len(b)) < propLen {
		return Subscribe{}, fmt.Errorf("%w: properties body short", ErrMalformedPacket)
	}
	propBody := b[:propLen]
	b = b[propLen:]
	for len(propBody) > 0 {
		pid, n, err := decodeVarint(propBody)
		if err != nil {
			return Subscribe{}, fmt.Errorf("%w: subscribe property id: %v", ErrMalformedPacket, err)
		}
		propBody = propBody[n:]
		switch byte(pid) {
		case 0x0B: // Subscription Identifier
			sid, n, err := decodeVarint(propBody)
			if err != nil {
				return Subscribe{}, fmt.Errorf("%w: sub id: %v", ErrMalformedPacket, err)
			}
			s.SubscriptionIdentifier = &sid
			propBody = propBody[n:]
		case propUserProperty:
			_, n, err := decodeUTF8(propBody)
			if err != nil {
				return Subscribe{}, fmt.Errorf("%w: user prop key: %v", ErrMalformedPacket, err)
			}
			propBody = propBody[n:]
			_, n, err = decodeUTF8(propBody)
			if err != nil {
				return Subscribe{}, fmt.Errorf("%w: user prop value: %v", ErrMalformedPacket, err)
			}
			propBody = propBody[n:]
		default:
			return Subscribe{}, fmt.Errorf("%w: unknown subscribe property 0x%02x", ErrMalformedPacket, pid)
		}
	}
	// Payload: one or more (Topic Filter, Options byte) pairs.
	for len(b) > 0 {
		filter, n, err := decodeUTF8(b)
		if err != nil {
			return Subscribe{}, fmt.Errorf("%w: subscribe filter: %v", ErrMalformedPacket, err)
		}
		b = b[n:]
		if len(b) < 1 {
			return Subscribe{}, fmt.Errorf("%w: subscribe options byte missing", ErrMalformedPacket)
		}
		opts := b[0]
		b = b[1:]
		if opts&0xC0 != 0 {
			return Subscribe{}, fmt.Errorf("%w: reserved subscribe-options bits set", ErrMalformedPacket)
		}
		s.Filters = append(s.Filters, Subscription{
			Filter:            filter,
			QoS:               opts & 0x03,
			NoLocal:           opts&0x04 != 0,
			RetainAsPublished: opts&0x08 != 0,
			RetainHandling:    (opts >> 4) & 0x03,
		})
	}
	if len(s.Filters) == 0 {
		return Subscribe{}, fmt.Errorf("%w: subscribe carries no filters", ErrMalformedPacket)
	}
	return s, nil
}

// EncodeSuback serialises a SUBACK response: Packet Identifier +
// empty properties + one reason code per subscription.
func EncodeSuback(packetID uint16, reasons []ReasonCode) []byte {
	variable := encodeUint16(nil, packetID)
	variable = encodeVarint(variable, 0) // no properties
	for _, r := range reasons {
		variable = append(variable, byte(r))
	}
	out := []byte{byte(PacketSuback) << 4}
	out = encodeVarint(out, uint32(len(variable)))
	return append(out, variable...)
}

// Unsubscribe carries an UNSUBSCRIBE packet (Section 3.10).
type Unsubscribe struct {
	PacketIdentifier uint16
	Filters          []string
}

// DecodeUnsubscribe parses the variable header + payload.
func DecodeUnsubscribe(b []byte) (Unsubscribe, error) {
	var u Unsubscribe
	id, n, err := decodeUint16(b)
	if err != nil {
		return Unsubscribe{}, fmt.Errorf("%w: packet id: %v", ErrMalformedPacket, err)
	}
	u.PacketIdentifier = id
	b = b[n:]
	propLen, n, err := decodeVarint(b)
	if err != nil {
		return Unsubscribe{}, fmt.Errorf("%w: property length: %v", ErrMalformedPacket, err)
	}
	b = b[n:]
	if uint32(len(b)) < propLen {
		return Unsubscribe{}, fmt.Errorf("%w: properties body short", ErrMalformedPacket)
	}
	// Slice 3 ignores unsubscribe properties; walk past them.
	b = b[propLen:]
	for len(b) > 0 {
		filter, n, err := decodeUTF8(b)
		if err != nil {
			return Unsubscribe{}, fmt.Errorf("%w: unsubscribe filter: %v", ErrMalformedPacket, err)
		}
		u.Filters = append(u.Filters, filter)
		b = b[n:]
	}
	if len(u.Filters) == 0 {
		return Unsubscribe{}, fmt.Errorf("%w: unsubscribe carries no filters", ErrMalformedPacket)
	}
	return u, nil
}

// EncodeUnsuback serialises an UNSUBACK response.
func EncodeUnsuback(packetID uint16, reasons []ReasonCode) []byte {
	variable := encodeUint16(nil, packetID)
	variable = encodeVarint(variable, 0)
	for _, r := range reasons {
		variable = append(variable, byte(r))
	}
	out := []byte{byte(PacketUnsuback) << 4}
	out = encodeVarint(out, uint32(len(variable)))
	return append(out, variable...)
}
