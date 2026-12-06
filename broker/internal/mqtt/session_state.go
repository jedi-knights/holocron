package mqtt

import "time"

// pendingDelivery captures everything the listener needs to re-
// encode one server-to-client PUBLISH frame on reconnect. Stored
// in mqttSessionAttachment and handed to EncodePublish verbatim
// (with DUP=1 set) when a non-CleanStart reconnect arrives.
//
// ExpiresAt is the wall-clock instant after which this entry
// should be dropped instead of replayed (Section 3.3.2.3.3 Message
// Expiry Interval). Zero-value time means "no expiry" per the
// spec.
type pendingDelivery struct {
	Topic     string
	Payload   []byte
	QoS       uint8
	PacketID  uint16
	ExpiresAt time.Time
}

// mqttSessionAttachment is the slice-5 attachment hung on
// session.Store.Session.Attachment so QoS-1 inflight state outlives
// the TCP connection it was issued on. The scope is intentionally
// narrow — subscriptions, router registrations, and granted-QoS
// bookkeeping stay per-conn; a reconnecting client re-sends
// SUBSCRIBE and picks up any inflight entries this attachment
// preserved.
//
// Section 4.4 motivates the scope: "When a Client reconnects with
// Clean Start set to 0, both the Client and the Server MUST
// re-send any unacknowledged PUBLISH packets (where QoS > 0) and
// PUBREL packets using their original Packet Identifiers". The
// attachment carries exactly those packets; everything else
// re-arms on resubscribe.
type mqttSessionAttachment struct {
	// Inflight is a snapshot of the connState.outboundInflight
	// map at the moment the prior conn died. Each entry gets
	// re-written as a PUBLISH with DUP=1 on next successful
	// CONNECT. The packet identifier is preserved so the client's
	// side of the inflight correlation still matches.
	Inflight map[uint16]pendingDelivery

	// NextPacketID is the next value the server-side allocator
	// should hand out after reattaching. Carried across so a
	// reconnected client does not receive two concurrent messages
	// sharing an id.
	NextPacketID uint16
}
