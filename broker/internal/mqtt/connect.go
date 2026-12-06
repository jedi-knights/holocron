package mqtt

import "fmt"

// Property identifiers used by CONNECT and CONNACK (Section 2.2.2
// Table 2-4). Named per the spec's property names, lower-case +
// underscores dropped. Only the identifiers used in slice 1 appear
// here; later slices extend the catalogue.
const (
	propSessionExpiryInterval      byte = 0x11
	propAssignedClientIdentifier   byte = 0x12
	propServerKeepAlive            byte = 0x13
	propAuthenticationMethod       byte = 0x15
	propAuthenticationData         byte = 0x16
	propRequestProblemInformation  byte = 0x17
	propRequestResponseInformation byte = 0x19
	propResponseInformation        byte = 0x1A
	propServerReference            byte = 0x1C
	propReasonString               byte = 0x1F
	propReceiveMaximum             byte = 0x21
	propTopicAliasMaximum          byte = 0x22
	propMaximumQoS                 byte = 0x24
	propRetainAvailable            byte = 0x25
	propUserProperty               byte = 0x26
	propMaximumPacketSize          byte = 0x27
	propWildcardSubAvailable       byte = 0x28
	propSubscriptionIDAvailable    byte = 0x29
	propSharedSubAvailable         byte = 0x2A
)

// UserProperty is one key/value entry in the per-packet User
// Property list (Section 2.2.2.4). Multiple entries with the same
// key are legal — the list is explicitly ordered, not a map.
type UserProperty struct {
	Key   string
	Value string
}

// Connect carries every field of an MQTT 5.0 CONNECT packet
// (Section 3.1). Optional primitive fields use pointers so a nil
// value precisely signals "property not present on the wire" —
// MQTT distinguishes absent from zero on several fields (e.g.
// SessionExpiryInterval = 0 means "end session on disconnect"
// while absent means "use the broker default").
type Connect struct {
	ProtocolName    string
	ProtocolVersion ProtocolVersion
	CleanStart      bool
	WillFlag        bool
	WillQoS         uint8
	WillRetain      bool
	UserNameFlag    bool
	PasswordFlag    bool
	KeepAlive       uint16
	ClientID        string
	UserName        string
	Password        []byte

	// CONNECT Properties (Section 3.1.2.11). Later slices add
	// Will Properties + Will Topic + Will Payload when WillFlag is
	// set — slice 1 decodes the flag but ignores the remaining
	// Will fields so a Will-carrying CONNECT is still accepted
	// (with the Will silently dropped until slice 4 handles it).
	SessionExpiryInterval      *uint32
	ReceiveMaximum             *uint16
	MaximumPacketSize          *uint32
	TopicAliasMaximum          *uint16
	RequestResponseInformation *uint8
	RequestProblemInformation  *uint8
	AuthenticationMethod       *string
	AuthenticationData         []byte
	UserProperties             []UserProperty

	// Will-message fields populated when WillFlag is set (slice 10).
	// WillTopic + WillPayload are the message the broker publishes
	// when the client disconnects ungracefully (socket drop, keep-
	// alive expired). A clean DISCONNECT drops the Will. Will
	// Properties — Message Expiry Interval, Payload Format
	// Indicator, Content Type, etc. — are decoded to keep
	// decoder alignment correct but not materialised unless a
	// slice needs them. Slice 25 materialises Will Delay
	// Interval (Section 3.1.3.2.2) which delays publish after
	// disconnect so a reconnect inside the window can cancel it.
	WillTopic         string
	WillPayload       []byte
	WillDelayInterval uint32
}

// Connack carries every field of an MQTT 5.0 CONNACK packet
// (Section 3.2). Same optional-pointer convention as Connect.
type Connack struct {
	SessionPresent bool
	ReasonCode     ReasonCode

	// CONNACK Properties (Section 3.2.2.3). Only the subset the
	// slice-1 handler needs is materialised; later slices extend
	// (ResponseInformation, ServerReference, etc.).
	SessionExpiryInterval           *uint32
	ReceiveMaximum                  *uint16
	MaximumQoS                      *uint8
	RetainAvailable                 *uint8
	MaximumPacketSize               *uint32
	AssignedClientIdentifier        *string
	TopicAliasMaximum               *uint16
	ReasonString                    *string
	UserProperties                  []UserProperty
	WildcardSubscriptionAvailable   *uint8
	SubscriptionIdentifierAvailable *uint8
	SharedSubscriptionAvailable     *uint8
	ServerKeepAlive                 *uint16
	AuthenticationMethod            *string
	AuthenticationData              []byte
}

// EncodeConnack serialises c to a complete MQTT 5.0 CONNACK packet
// including fixed header. The caller writes the returned bytes to
// the wire verbatim.
func EncodeConnack(c Connack) []byte {
	// Variable header: Connect Acknowledge Flags (1 byte), Reason
	// Code (1 byte), Property Length + Properties.
	var flags byte
	if c.SessionPresent {
		flags = 0x01
	}

	props := encodeConnackProperties(c)
	variable := make([]byte, 0, 2+len(props))
	variable = append(variable, flags, byte(c.ReasonCode))
	variable = append(variable, props...)

	remaining := uint32(len(variable))
	out := make([]byte, 0, 1+4+len(variable))
	out = append(out, byte(PacketConnack)<<4)
	out = encodeVarint(out, remaining)
	out = append(out, variable...)
	return out
}

// DecodeConnect parses a CONNECT packet's *variable header + payload*
// — the caller has already peeled off the fixed header and confirmed
// the packet type. b is exactly Remaining Length bytes.
func DecodeConnect(b []byte) (Connect, error) {
	var c Connect

	// Protocol Name (UTF-8 String, Section 3.1.2.1).
	name, n, err := decodeUTF8(b)
	if err != nil {
		return Connect{}, fmt.Errorf("%w: protocol name: %v", ErrMalformedPacket, err)
	}
	c.ProtocolName = name
	b = b[n:]

	// Protocol Version (1 byte, Section 3.1.2.2).
	if len(b) < 1 {
		return Connect{}, fmt.Errorf("%w: short protocol version", ErrMalformedPacket)
	}
	c.ProtocolVersion = ProtocolVersion(b[0])
	b = b[1:]

	// Connect Flags (1 byte, Section 3.1.2.3). Reserved bit (bit 0)
	// must be 0; the standard requires rejecting non-zero reserved
	// bits as a Malformed Packet.
	if len(b) < 1 {
		return Connect{}, fmt.Errorf("%w: short connect flags", ErrMalformedPacket)
	}
	flags := b[0]
	if flags&0x01 != 0 {
		return Connect{}, fmt.Errorf("%w: reserved connect flags bit is set", ErrMalformedPacket)
	}
	c.CleanStart = flags&0x02 != 0
	c.WillFlag = flags&0x04 != 0
	c.WillQoS = (flags >> 3) & 0x03
	c.WillRetain = flags&0x20 != 0
	c.PasswordFlag = flags&0x40 != 0
	c.UserNameFlag = flags&0x80 != 0
	b = b[1:]

	// Keep Alive (uint16, Section 3.1.2.10).
	keepAlive, n, err := decodeUint16(b)
	if err != nil {
		return Connect{}, fmt.Errorf("%w: keep alive: %v", ErrMalformedPacket, err)
	}
	c.KeepAlive = keepAlive
	b = b[n:]

	// Properties (Section 3.1.2.11).
	propLen, n, err := decodeVarint(b)
	if err != nil {
		return Connect{}, fmt.Errorf("%w: property length: %v", ErrMalformedPacket, err)
	}
	b = b[n:]
	if uint32(len(b)) < propLen {
		return Connect{}, fmt.Errorf("%w: properties body short", ErrMalformedPacket)
	}
	propBody := b[:propLen]
	b = b[propLen:]
	if err := decodeConnectProperties(propBody, &c); err != nil {
		return Connect{}, err
	}

	// Payload — Client Identifier (Section 3.1.3.1) is always first.
	clientID, n, err := decodeUTF8(b)
	if err != nil {
		return Connect{}, fmt.Errorf("%w: client id: %v", ErrMalformedPacket, err)
	}
	c.ClientID = clientID
	b = b[n:]

	// Will-message decoding (slice 10). Property block is walked
	// but not materialised; slice 10 publishes the Will
	// immediately on ungraceful disconnect without honoring Delay
	// Interval or Message Expiry.
	if c.WillFlag {
		willPropLen, n, err := decodeVarint(b)
		if err != nil {
			return Connect{}, fmt.Errorf("%w: will property length: %v", ErrMalformedPacket, err)
		}
		b = b[n:]
		if uint32(len(b)) < willPropLen {
			return Connect{}, fmt.Errorf("%w: will properties short", ErrMalformedPacket)
		}
		// Walk the Will Properties block looking for Will Delay
		// Interval (0x18, uint32). Every other property is
		// length-skipped to keep alignment. Unknown property ids
		// are tolerated here — the Will Properties catalogue is
		// stable enough that a client sending an unknown property
		// should not kill the handshake; the decoder in slice-14's
		// skipPublishProperty catches the universe of identifiers
		// but Will Properties use a slightly different set, so we
		// just scan for 0x18 and otherwise trust the length.
		willProps := b[:willPropLen]
		b = b[willPropLen:]
		for i := 0; i < len(willProps); {
			id := willProps[i]
			i++
			if id == 0x18 && i+4 <= len(willProps) {
				c.WillDelayInterval = uint32(willProps[i])<<24 |
					uint32(willProps[i+1])<<16 |
					uint32(willProps[i+2])<<8 |
					uint32(willProps[i+3])
				i += 4
				continue
			}
			// Length-skip any other property via the shared
			// publish-property walker; it handles the common
			// typed shapes and returns the byte count consumed.
			var dummy Publish
			rest := willProps[i:]
			if _, err := skipPublishProperty(id, &rest, &dummy); err != nil {
				return Connect{}, fmt.Errorf("%w: will property 0x%02x: %v", ErrMalformedPacket, id, err)
			}
			i = len(willProps) - len(rest)
		}
		willTopic, n, err := decodeUTF8(b)
		if err != nil {
			return Connect{}, fmt.Errorf("%w: will topic: %v", ErrMalformedPacket, err)
		}
		c.WillTopic = willTopic
		b = b[n:]
		willPayload, n, err := decodeBinary(b)
		if err != nil {
			return Connect{}, fmt.Errorf("%w: will payload: %v", ErrMalformedPacket, err)
		}
		c.WillPayload = willPayload
		b = b[n:]
	}

	if c.UserNameFlag {
		userName, n, err := decodeUTF8(b)
		if err != nil {
			return Connect{}, fmt.Errorf("%w: user name: %v", ErrMalformedPacket, err)
		}
		c.UserName = userName
		b = b[n:]
	}
	if c.PasswordFlag {
		password, n, err := decodeBinary(b)
		if err != nil {
			return Connect{}, fmt.Errorf("%w: password: %v", ErrMalformedPacket, err)
		}
		c.Password = password
		b = b[n:]
	}
	if len(b) != 0 {
		return Connect{}, fmt.Errorf("%w: %d trailing bytes after payload", ErrMalformedPacket, len(b))
	}
	return c, nil
}

// decodeConnectProperties walks b (exactly the properties-body bytes)
// and fills the property fields of c. Unknown identifiers surface as
// ErrMalformedPacket — the spec forbids silent discard.
func decodeConnectProperties(b []byte, c *Connect) error {
	for len(b) > 0 {
		id, n, err := decodeVarint(b)
		if err != nil {
			return fmt.Errorf("%w: property identifier: %v", ErrMalformedPacket, err)
		}
		b = b[n:]
		switch byte(id) {
		case propSessionExpiryInterval:
			v, n, err := decodeUint32(b)
			if err != nil {
				return fmt.Errorf("%w: session expiry: %v", ErrMalformedPacket, err)
			}
			c.SessionExpiryInterval = &v
			b = b[n:]
		case propReceiveMaximum:
			v, n, err := decodeUint16(b)
			if err != nil {
				return fmt.Errorf("%w: receive maximum: %v", ErrMalformedPacket, err)
			}
			c.ReceiveMaximum = &v
			b = b[n:]
		case propMaximumPacketSize:
			v, n, err := decodeUint32(b)
			if err != nil {
				return fmt.Errorf("%w: maximum packet size: %v", ErrMalformedPacket, err)
			}
			c.MaximumPacketSize = &v
			b = b[n:]
		case propTopicAliasMaximum:
			v, n, err := decodeUint16(b)
			if err != nil {
				return fmt.Errorf("%w: topic alias max: %v", ErrMalformedPacket, err)
			}
			c.TopicAliasMaximum = &v
			b = b[n:]
		case propRequestResponseInformation:
			if len(b) < 1 {
				return fmt.Errorf("%w: request response info", ErrMalformedPacket)
			}
			v := b[0]
			c.RequestResponseInformation = &v
			b = b[1:]
		case propRequestProblemInformation:
			if len(b) < 1 {
				return fmt.Errorf("%w: request problem info", ErrMalformedPacket)
			}
			v := b[0]
			c.RequestProblemInformation = &v
			b = b[1:]
		case propAuthenticationMethod:
			v, n, err := decodeUTF8(b)
			if err != nil {
				return fmt.Errorf("%w: auth method: %v", ErrMalformedPacket, err)
			}
			c.AuthenticationMethod = &v
			b = b[n:]
		case propAuthenticationData:
			v, n, err := decodeBinary(b)
			if err != nil {
				return fmt.Errorf("%w: auth data: %v", ErrMalformedPacket, err)
			}
			c.AuthenticationData = v
			b = b[n:]
		case propUserProperty:
			k, n, err := decodeUTF8(b)
			if err != nil {
				return fmt.Errorf("%w: user property key: %v", ErrMalformedPacket, err)
			}
			b = b[n:]
			v, n, err := decodeUTF8(b)
			if err != nil {
				return fmt.Errorf("%w: user property value: %v", ErrMalformedPacket, err)
			}
			c.UserProperties = append(c.UserProperties, UserProperty{Key: k, Value: v})
			b = b[n:]
		default:
			return fmt.Errorf("%w: unknown connect property id 0x%02x", ErrMalformedPacket, id)
		}
	}
	return nil
}

// encodeConnackProperties serialises c's property fields to a block
// prefixed with its Variable Byte Integer length (Section 2.2.2).
func encodeConnackProperties(c Connack) []byte {
	// Build the property body first so we know its length.
	body := make([]byte, 0, 32)
	if c.SessionExpiryInterval != nil {
		body = append(body, propSessionExpiryInterval)
		body = encodeUint32(body, *c.SessionExpiryInterval)
	}
	if c.ReceiveMaximum != nil {
		body = append(body, propReceiveMaximum)
		body = encodeUint16(body, *c.ReceiveMaximum)
	}
	if c.MaximumQoS != nil {
		body = append(body, propMaximumQoS, *c.MaximumQoS)
	}
	if c.RetainAvailable != nil {
		body = append(body, propRetainAvailable, *c.RetainAvailable)
	}
	if c.MaximumPacketSize != nil {
		body = append(body, propMaximumPacketSize)
		body = encodeUint32(body, *c.MaximumPacketSize)
	}
	if c.AssignedClientIdentifier != nil {
		body = append(body, propAssignedClientIdentifier)
		body = encodeUTF8(body, *c.AssignedClientIdentifier)
	}
	if c.TopicAliasMaximum != nil {
		body = append(body, propTopicAliasMaximum)
		body = encodeUint16(body, *c.TopicAliasMaximum)
	}
	if c.ReasonString != nil {
		body = append(body, propReasonString)
		body = encodeUTF8(body, *c.ReasonString)
	}
	for _, up := range c.UserProperties {
		body = append(body, propUserProperty)
		body = encodeUTF8(body, up.Key)
		body = encodeUTF8(body, up.Value)
	}
	if c.WildcardSubscriptionAvailable != nil {
		body = append(body, propWildcardSubAvailable, *c.WildcardSubscriptionAvailable)
	}
	if c.SubscriptionIdentifierAvailable != nil {
		body = append(body, propSubscriptionIDAvailable, *c.SubscriptionIdentifierAvailable)
	}
	if c.SharedSubscriptionAvailable != nil {
		body = append(body, propSharedSubAvailable, *c.SharedSubscriptionAvailable)
	}
	if c.ServerKeepAlive != nil {
		body = append(body, propServerKeepAlive)
		body = encodeUint16(body, *c.ServerKeepAlive)
	}
	if c.AuthenticationMethod != nil {
		body = append(body, propAuthenticationMethod)
		body = encodeUTF8(body, *c.AuthenticationMethod)
	}
	if c.AuthenticationData != nil {
		body = append(body, propAuthenticationData)
		body = encodeBinary(body, c.AuthenticationData)
	}
	out := make([]byte, 0, 4+len(body))
	out = encodeVarint(out, uint32(len(body)))
	out = append(out, body...)
	return out
}
