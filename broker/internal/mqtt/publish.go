package mqtt

import "fmt"

// Publish carries every level of an MQTT 5.0 PUBLISH packet
// (Section 3.3).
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

	// TopicAlias (Section 3.3.2.3.4) is a client-to-server
	// bandwidth optimization: a non-zero alias refers back to a
	// topic name previously registered with the same alias on
	// this connection. The listener's handlePublish resolves /
	// registers aliases; the decoder just surfaces the property.
	// Nil means the publish does not carry a Topic Alias.
	TopicAlias *uint16

	// SubscriptionIdentifier (Section 3.8.2.1.2) is included on
	// server-to-client PUBLISH frames so the client can correlate
	// the delivery to the SUBSCRIBE that caused it. Nil omits the
	// property; non-nil writes 0x0B + a Variable Byte Integer
	// encoding of the id.
	SubscriptionIdentifier *uint32

	// MessageExpiryInterval (Section 3.3.2.3.3) bounds how long
	// the server will hold the message for a disconnected QoS 1
	// subscriber before giving up. Nil omits the property; a
	// value of 0 means "no expiry" per the spec.
	MessageExpiryInterval *uint32

	// PayloadFormatIndicator (Section 3.3.2.3.2): 0 = unspecified
	// bytes (default), 1 = UTF-8 string. The broker passes this
	// property through to subscribers unchanged so UTF-8-aware
	// clients can skip decoding when the publisher asserts
	// non-UTF-8 payloads.
	PayloadFormatIndicator *uint8

	// ContentType (Section 3.3.2.3.4) names the payload's MIME-like
	// type (e.g. "application/json"). Pass-through only.
	ContentType *string

	// ResponseTopic (Section 3.3.2.3.5) is the topic name the
	// subscriber should publish its reply to. Together with
	// CorrelationData this implements MQTT request/response.
	ResponseTopic *string

	// CorrelationData (Section 3.3.2.3.6) is opaque binary the
	// subscriber echoes on its reply so the publisher can match
	// response to request. Nil distinguishes "property absent"
	// from "property present, zero bytes".
	CorrelationData []byte
	correlationSet  bool

	// UserProperties (Section 3.3.2.3.7) is a list of UTF-8 pairs
	// the broker passes through to subscribers in the same order.
	// MQTT allows duplicate keys.
	UserProperties []UserProperty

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
	// Length + Properties + Payload. Slice 15 encodes the Topic
	// Alias property (0x23) when set so the outbound-alias flow
	// in listener.go can register/reuse per-conn aliases
	// (Section 3.3.2.3.4).
	variable := encodeUTF8(nil, p.TopicName)
	if p.QoS > 0 {
		variable = encodeUint16(variable, p.PacketIdentifier)
	}
	var props []byte
	if p.PayloadFormatIndicator != nil {
		props = append(props, 0x01, *p.PayloadFormatIndicator)
	}
	if p.MessageExpiryInterval != nil {
		props = append(props, 0x02)
		props = encodeUint32(props, *p.MessageExpiryInterval)
	}
	if p.ContentType != nil {
		props = append(props, 0x03)
		props = encodeUTF8(props, *p.ContentType)
	}
	if p.ResponseTopic != nil {
		props = append(props, 0x08)
		props = encodeUTF8(props, *p.ResponseTopic)
	}
	if p.correlationSet {
		props = append(props, 0x09)
		props = encodeBinary(props, p.CorrelationData)
	}
	if p.TopicAlias != nil {
		props = append(props, 0x23)
		props = encodeUint16(props, *p.TopicAlias)
	}
	if p.SubscriptionIdentifier != nil {
		props = append(props, 0x0B)
		props = encodeVarint(props, *p.SubscriptionIdentifier)
	}
	for _, up := range p.UserProperties {
		props = append(props, 0x26)
		props = encodeUTF8(props, up.Key)
		props = encodeUTF8(props, up.Value)
	}
	variable = encodeVarint(variable, uint32(len(props)))
	variable = append(variable, props...)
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
	propBody := b[:propLen]
	b = b[propLen:]
	// Walk the property block for the subset we materialise.
	// Other identifiers are consumed-and-discarded so alignment
	// holds for Payload. The MQTT 5.0 spec permits every property
	// here (Payload Format Indicator, Content Type, Response
	// Topic, Correlation Data, User Property, Subscription
	// Identifier, Message Expiry Interval, Topic Alias) — slice 14
	// surfaces Topic Alias; others get a byte-counted skip.
	for len(propBody) > 0 {
		pid, pn, err := decodeVarint(propBody)
		if err != nil {
			return Publish{}, fmt.Errorf("%w: publish property id: %v", ErrMalformedPacket, err)
		}
		propBody = propBody[pn:]
		skipped, err := skipPublishProperty(byte(pid), &propBody, &p)
		if err != nil {
			return Publish{}, err
		}
		_ = skipped
	}
	p.Payload = append([]byte(nil), b...)
	return p, nil
}

// skipPublishProperty consumes one typed property from *body.
// Materialises Topic Alias (0x23) on p; all other properties are
// length-skipped so the Payload offset stays correct. Returns the
// number of bytes consumed from *body (updated in place) and an
// error on malformed length-prefixed strings/binary/varints.
func skipPublishProperty(id byte, body *[]byte, p *Publish) (int, error) {
	switch id {
	case 0x23: // Topic Alias — uint16
		v, n, err := decodeUint16(*body)
		if err != nil {
			return 0, fmt.Errorf("%w: topic alias: %v", ErrMalformedPacket, err)
		}
		p.TopicAlias = &v
		*body = (*body)[n:]
		return n, nil
	case 0x01: // Payload Format Indicator — byte (slice 29)
		if len(*body) < 1 {
			return 0, fmt.Errorf("%w: short byte property 0x%02x", ErrMalformedPacket, id)
		}
		v := (*body)[0]
		p.PayloadFormatIndicator = &v
		*body = (*body)[1:]
		return 1, nil
	case 0x17, 0x19, 0x24, 0x25, 0x28, 0x29, 0x2A: // single-byte props
		if len(*body) < 1 {
			return 0, fmt.Errorf("%w: short byte property 0x%02x", ErrMalformedPacket, id)
		}
		*body = (*body)[1:]
		return 1, nil
	case 0x02: // Message Expiry Interval — uint32 (slice 28)
		if len(*body) < 4 {
			return 0, fmt.Errorf("%w: short uint32 property 0x%02x", ErrMalformedPacket, id)
		}
		v := uint32((*body)[0])<<24 | uint32((*body)[1])<<16 | uint32((*body)[2])<<8 | uint32((*body)[3])
		p.MessageExpiryInterval = &v
		*body = (*body)[4:]
		return 4, nil
	case 0x11: // Session Expiry Interval — uint32 (length-skipped)
		if len(*body) < 4 {
			return 0, fmt.Errorf("%w: short uint32 property 0x%02x", ErrMalformedPacket, id)
		}
		*body = (*body)[4:]
		return 4, nil
	case 0x13, 0x21, 0x22: // uint16: Server Keep Alive, Receive Maximum, Topic Alias Maximum
		if len(*body) < 2 {
			return 0, fmt.Errorf("%w: short uint16 property 0x%02x", ErrMalformedPacket, id)
		}
		*body = (*body)[2:]
		return 2, nil
	case 0x03: // Content Type — UTF-8 string (slice 30)
		v, n, err := decodeUTF8(*body)
		if err != nil {
			return 0, fmt.Errorf("%w: content type: %v", ErrMalformedPacket, err)
		}
		p.ContentType = &v
		*body = (*body)[n:]
		return n, nil
	case 0x08: // Response Topic — UTF-8 string (slice 30)
		v, n, err := decodeUTF8(*body)
		if err != nil {
			return 0, fmt.Errorf("%w: response topic: %v", ErrMalformedPacket, err)
		}
		p.ResponseTopic = &v
		*body = (*body)[n:]
		return n, nil
	case 0x09: // Correlation Data — Binary (slice 30)
		v, n, err := decodeBinary(*body)
		if err != nil {
			return 0, fmt.Errorf("%w: correlation data: %v", ErrMalformedPacket, err)
		}
		p.CorrelationData = v
		p.correlationSet = true
		*body = (*body)[n:]
		return n, nil
	case 0x12, 0x15, 0x1A, 0x1C, 0x1F: // other UTF-8 string props
		_, n, err := decodeUTF8(*body)
		if err != nil {
			return 0, fmt.Errorf("%w: string property 0x%02x: %v", ErrMalformedPacket, id, err)
		}
		*body = (*body)[n:]
		return n, nil
	case 0x16: // Binary Data: Authentication Data (length-skipped)
		_, n, err := decodeBinary(*body)
		if err != nil {
			return 0, fmt.Errorf("%w: binary property 0x%02x: %v", ErrMalformedPacket, id, err)
		}
		*body = (*body)[n:]
		return n, nil
	case 0x26: // User Property — UTF-8 pair (slice 31)
		k, n, err := decodeUTF8(*body)
		if err != nil {
			return 0, fmt.Errorf("%w: user property key: %v", ErrMalformedPacket, err)
		}
		*body = (*body)[n:]
		v, m, err := decodeUTF8(*body)
		if err != nil {
			return 0, fmt.Errorf("%w: user property value: %v", ErrMalformedPacket, err)
		}
		*body = (*body)[m:]
		p.UserProperties = append(p.UserProperties, UserProperty{Key: k, Value: v})
		return n + m, nil
	case 0x0B: // Subscription Identifier — Variable Byte Integer
		_, n, err := decodeVarint(*body)
		if err != nil {
			return 0, fmt.Errorf("%w: subscription id: %v", ErrMalformedPacket, err)
		}
		*body = (*body)[n:]
		return n, nil
	default:
		return 0, fmt.Errorf("%w: unknown publish property 0x%02x", ErrMalformedPacket, id)
	}
}
