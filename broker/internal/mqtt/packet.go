package mqtt

// PacketType is the 4-bit identifier in byte 1 of every MQTT control
// packet's fixed header (Section 2.1.2). The value is the high
// nibble of byte 1; the low nibble carries per-type flags.
type PacketType uint8

// MQTT 5.0 control packet types (Section 2.1.2 Table 2-1).
const (
	PacketReserved    PacketType = 0
	PacketConnect     PacketType = 1
	PacketConnack     PacketType = 2
	PacketPublish     PacketType = 3
	PacketPuback      PacketType = 4
	PacketPubrec      PacketType = 5
	PacketPubrel      PacketType = 6
	PacketPubcomp     PacketType = 7
	PacketSubscribe   PacketType = 8
	PacketSuback      PacketType = 9
	PacketUnsubscribe PacketType = 10
	PacketUnsuback    PacketType = 11
	PacketPingreq     PacketType = 12
	PacketPingresp    PacketType = 13
	PacketDisconnect  PacketType = 14
	PacketAuth        PacketType = 15
)

// String returns the canonical name of the packet type for diagnostic
// output. Unknown values render as "UNKNOWN(n)".
func (p PacketType) String() string {
	switch p {
	case PacketConnect:
		return "CONNECT"
	case PacketConnack:
		return "CONNACK"
	case PacketPublish:
		return "PUBLISH"
	case PacketPuback:
		return "PUBACK"
	case PacketPubrec:
		return "PUBREC"
	case PacketPubrel:
		return "PUBREL"
	case PacketPubcomp:
		return "PUBCOMP"
	case PacketSubscribe:
		return "SUBSCRIBE"
	case PacketSuback:
		return "SUBACK"
	case PacketUnsubscribe:
		return "UNSUBSCRIBE"
	case PacketUnsuback:
		return "UNSUBACK"
	case PacketPingreq:
		return "PINGREQ"
	case PacketPingresp:
		return "PINGRESP"
	case PacketDisconnect:
		return "DISCONNECT"
	case PacketAuth:
		return "AUTH"
	default:
		return "UNKNOWN"
	}
}

// ProtocolVersion identifies the MQTT level of a CONNECT packet. The
// adapter accepts only 5 (MQTT 5.0); older versions surface
// ReasonUnsupportedProtocolVersion on the CONNACK (Section 3.1.2.2).
type ProtocolVersion uint8

const ProtocolVersion50 ProtocolVersion = 5

// ReasonCode is the single-byte outcome code attached to CONNACK,
// PUBACK, PUBREC, PUBREL, PUBCOMP, SUBACK, UNSUBACK, DISCONNECT, and
// AUTH (Section 2.4). Codes 0x00–0x7F are success / normal; 0x80+
// are failures.
type ReasonCode uint8

// Subset of reason codes used by the slice-1 CONNECT/CONNACK path
// plus the ones MQTT clients most commonly expect (Section 2.4). The
// catalogue is extended as later slices need more codes.
const (
	ReasonSuccess                       ReasonCode = 0x00
	ReasonNormalDisconnection           ReasonCode = 0x00
	ReasonUnspecifiedError              ReasonCode = 0x80
	ReasonMalformedPacket               ReasonCode = 0x81
	ReasonProtocolError                 ReasonCode = 0x82
	ReasonImplementationSpecificError   ReasonCode = 0x83
	ReasonUnsupportedProtocolVersion    ReasonCode = 0x84
	ReasonClientIdentifierNotValid      ReasonCode = 0x85
	ReasonBadUserNameOrPassword         ReasonCode = 0x86
	ReasonNotAuthorized                 ReasonCode = 0x87
	ReasonServerUnavailable             ReasonCode = 0x88
	ReasonServerBusy                    ReasonCode = 0x89
	ReasonBanned                        ReasonCode = 0x8A
	ReasonBadAuthenticationMethod       ReasonCode = 0x8C
	ReasonKeepAliveTimeout              ReasonCode = 0x8D
	ReasonSessionTakenOver              ReasonCode = 0x8E
	ReasonTopicFilterInvalid            ReasonCode = 0x8F
	ReasonTopicNameInvalid              ReasonCode = 0x90
	ReasonPacketIdentifierInUse         ReasonCode = 0x91
	ReasonPacketIdentifierNotFound      ReasonCode = 0x92
	ReasonReceiveMaximumExceeded        ReasonCode = 0x93
	ReasonPayloadFormatInvalid          ReasonCode = 0x99
	ReasonRetainNotSupported            ReasonCode = 0x9A
	ReasonQoSNotSupported               ReasonCode = 0x9B
	ReasonServerMoved                   ReasonCode = 0x9D
	ReasonSharedSubscriptionsNotAllowed ReasonCode = 0x9E
)

// IsError reports whether the reason code is a failure. True for
// codes 0x80 and above; false for 0x00–0x7F.
func (r ReasonCode) IsError() bool { return r >= 0x80 }
