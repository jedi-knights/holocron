package proto

import (
	"bytes"
	"testing"
)

// TestQueueCreateRequest_RoundTrip covers every field including a
// non-empty DLQ target and a positive max-delivery count.
func TestQueueCreateRequest_RoundTrip(t *testing.T) {
	// Arrange
	req := QueueCreateRequest{
		Name:                "orders",
		VisibilityTimeoutMs: 30_000,
		MaxDeliveryCount:    5,
		DeadLetterQueue:     "orders.dlq",
	}

	// Act
	got, err := DecodeQueueCreateRequest(req.Encode())
	if err != nil {
		t.Fatalf("DecodeQueueCreateRequest: %v", err)
	}

	// Assert
	if got != req {
		t.Errorf("round-trip: got %+v, want %+v", got, req)
	}
}

// TestQueueCreateRequest_RoundTripZeroValues confirms a queue with no
// options encodes back cleanly — no DLQ, no visibility timeout.
func TestQueueCreateRequest_RoundTripZeroValues(t *testing.T) {
	// Arrange
	req := QueueCreateRequest{Name: "plain"}

	// Act
	got, err := DecodeQueueCreateRequest(req.Encode())
	if err != nil {
		t.Fatalf("DecodeQueueCreateRequest: %v", err)
	}

	// Assert
	if got != req {
		t.Errorf("round-trip: got %+v, want %+v", got, req)
	}
}

// TestDecodeQueueCreateRequest_RejectsTruncated covers the two
// truncation edges: header-too-short and body-too-short.
func TestDecodeQueueCreateRequest_RejectsTruncated(t *testing.T) {
	// Act / Assert — empty buffer is rejected at the name length prefix.
	if _, err := DecodeQueueCreateRequest(nil); err == nil {
		t.Error("expected error for empty buffer")
	}
	// A name length prefix without enough subsequent bytes for the
	// fixed-size tail must also fail.
	tooShort := []byte{0, 0, 0, 1, 'x'} // 1-byte name, no VT/MDC/DLQ
	if _, err := DecodeQueueCreateRequest(tooShort); err == nil {
		t.Error("expected error for truncated QueueCreateRequest")
	}
}

// TestQueueConsumeRequest_RoundTrip exercises both fields with
// non-trivial strings.
func TestQueueConsumeRequest_RoundTrip(t *testing.T) {
	// Arrange
	req := QueueConsumeRequest{Queue: "orders", Consumer: "worker-7"}

	// Act
	got, err := DecodeQueueConsumeRequest(req.Encode())
	if err != nil {
		t.Fatalf("DecodeQueueConsumeRequest: %v", err)
	}

	// Assert
	if got != req {
		t.Errorf("round-trip: got %+v, want %+v", got, req)
	}
}

// TestQueueConsumeResponse_RoundTripHasMessage covers the common
// case — the response carries a delivery.
func TestQueueConsumeResponse_RoundTripHasMessage(t *testing.T) {
	// Arrange
	resp := QueueConsumeResponse{
		HasMessage:          true,
		DeliveryID:          42,
		DeliveryCount:       3,
		DeadlineAtUnixNanos: 1_700_000_000_000_000_000,
		Record: Record{
			Offset:    0, // server-assigned, zero on queue consume
			Timestamp: 1_700_000_000_000_000_000,
			Key:       []byte("k"),
			Value:     []byte("v"),
		},
	}

	// Act
	got, err := DecodeQueueConsumeResponse(resp.Encode())
	if err != nil {
		t.Fatalf("DecodeQueueConsumeResponse: %v", err)
	}

	// Assert — compare field-by-field; Record carries []byte which
	// is not a comparable scalar.
	if got.HasMessage != resp.HasMessage {
		t.Errorf("HasMessage: got %v, want %v", got.HasMessage, resp.HasMessage)
	}
	if got.DeliveryID != resp.DeliveryID {
		t.Errorf("DeliveryID: got %d, want %d", got.DeliveryID, resp.DeliveryID)
	}
	if got.DeliveryCount != resp.DeliveryCount {
		t.Errorf("DeliveryCount: got %d, want %d", got.DeliveryCount, resp.DeliveryCount)
	}
	if got.DeadlineAtUnixNanos != resp.DeadlineAtUnixNanos {
		t.Errorf("DeadlineAtUnixNanos: got %d, want %d", got.DeadlineAtUnixNanos, resp.DeadlineAtUnixNanos)
	}
	if !bytes.Equal(got.Record.Key, resp.Record.Key) {
		t.Errorf("Record.Key: got %q, want %q", got.Record.Key, resp.Record.Key)
	}
	if !bytes.Equal(got.Record.Value, resp.Record.Value) {
		t.Errorf("Record.Value: got %q, want %q", got.Record.Value, resp.Record.Value)
	}
}

// TestQueueConsumeResponse_RoundTripEmpty covers the queue-is-empty
// sentinel — HasMessage=false and nothing else.
func TestQueueConsumeResponse_RoundTripEmpty(t *testing.T) {
	// Arrange
	resp := QueueConsumeResponse{HasMessage: false}

	// Act
	got, err := DecodeQueueConsumeResponse(resp.Encode())
	if err != nil {
		t.Fatalf("DecodeQueueConsumeResponse: %v", err)
	}

	// Assert
	if got.HasMessage {
		t.Errorf("HasMessage: got true, want false")
	}
}

// TestQueueAckRequest_RoundTrip + nack round-trip. Both are single
// uint64 payloads; combined test keeps the surface tight.
func TestQueueAckNack_RoundTrip(t *testing.T) {
	// Arrange / Act / Assert — Ack.
	ack := QueueAckRequest{DeliveryID: 1234567890}
	gotAck, err := DecodeQueueAckRequest(ack.Encode())
	if err != nil {
		t.Fatalf("DecodeQueueAckRequest: %v", err)
	}
	if gotAck != ack {
		t.Errorf("Ack round-trip: got %+v, want %+v", gotAck, ack)
	}
	// Nack.
	nack := QueueNackRequest{DeliveryID: 987654321}
	gotNack, err := DecodeQueueNackRequest(nack.Encode())
	if err != nil {
		t.Fatalf("DecodeQueueNackRequest: %v", err)
	}
	if gotNack != nack {
		t.Errorf("Nack round-trip: got %+v, want %+v", gotNack, nack)
	}
}

// TestDecodeQueueAckRequest_RejectsTruncated exercises the short-body
// guard on the uint64 payload. Nack shares the same shape so one
// combined test covers both.
func TestDecodeQueueAckNack_RejectsTruncated(t *testing.T) {
	if _, err := DecodeQueueAckRequest(nil); err == nil {
		t.Error("ack: expected error for empty buffer")
	}
	if _, err := DecodeQueueAckRequest([]byte{1, 2, 3}); err == nil {
		t.Error("ack: expected error for truncated buffer")
	}
	if _, err := DecodeQueueNackRequest(nil); err == nil {
		t.Error("nack: expected error for empty buffer")
	}
	if _, err := DecodeQueueNackRequest([]byte{1, 2, 3}); err == nil {
		t.Error("nack: expected error for truncated buffer")
	}
}

// TestQueueOpcodes_Allocated proves the four new opcodes occupy the
// documented byte values. StableAPIVersion = 1 freezes the mapping;
// any change here is a wire-level break.
func TestQueueOpcodes_Allocated(t *testing.T) {
	cases := []struct {
		got  OpCode
		want uint8
		name string
	}{
		{OpQueueCreate, 0x1A, "OpQueueCreate"},
		{OpQueueConsume, 0x1B, "OpQueueConsume"},
		{OpQueueAck, 0x1C, "OpQueueAck"},
		{OpQueueNack, 0x1D, "OpQueueNack"},
	}
	for _, c := range cases {
		if uint8(c.got) != c.want {
			t.Errorf("%s: got 0x%02x, want 0x%02x", c.name, uint8(c.got), c.want)
		}
	}
}

// TestQueuePublishRequest_DelayMs_RoundTrip proves the per-message
// delivery delay survives encode/decode. DelayMs is appended at the
// END of the v12 QueuePublishRequest body, per the wire-v1
// extensibility contract (see extensibility_test.go).
func TestQueuePublishRequest_DelayMs_RoundTrip(t *testing.T) {
	// Arrange
	want := QueuePublishRequest{
		Queue:   "orders",
		Record:  Record{Key: []byte("k"), Value: []byte("v")},
		DelayMs: 900_000,
	}

	// Act
	got, err := DecodeQueuePublishRequest(want.Encode())

	// Assert
	if err != nil {
		t.Fatalf("DecodeQueuePublishRequest: %v", err)
	}
	if got.Queue != want.Queue {
		t.Errorf("Queue: got %q, want %q", got.Queue, want.Queue)
	}
	if got.DelayMs != want.DelayMs {
		t.Errorf("DelayMs: got %d, want %d", got.DelayMs, want.DelayMs)
	}
	if string(got.Record.Value) != string(want.Record.Value) {
		t.Errorf("Record.Value: got %q, want %q", got.Record.Value, want.Record.Value)
	}
}

// TestQueuePublishRequest_DelayMs_OmittedByOldClient pins the
// backwards-compatibility path: a pre-delay client encodes no DelayMs
// trailer, and the broker must read that as "no delay" rather than
// failing the decode. Constructed by encoding the exact pre-delay
// body shape (queue string + record) by hand.
func TestQueuePublishRequest_DelayMs_OmittedByOldClient(t *testing.T) {
	// Arrange — the v12-without-delay body: string + record, no trailer.
	legacy := encodeRecord(encodeString(nil, "orders"), Record{Value: []byte("v")})

	// Act
	got, err := DecodeQueuePublishRequest(legacy)

	// Assert
	if err != nil {
		t.Fatalf("DecodeQueuePublishRequest(legacy body): %v", err)
	}
	if got.Queue != "orders" {
		t.Errorf("Queue: got %q, want %q", got.Queue, "orders")
	}
	if got.DelayMs != 0 {
		t.Errorf("DelayMs: got %d, want 0 for a client that sent no delay", got.DelayMs)
	}
}

// TestQueuePublishRequest_DelayMs_ZeroEncodesLegacyBytes keeps the
// common case byte-identical to the pre-delay encoding, so adding the
// field costs nothing on the wire for callers that don't use it.
func TestQueuePublishRequest_DelayMs_ZeroEncodesLegacyBytes(t *testing.T) {
	// Arrange
	legacy := encodeRecord(encodeString(nil, "orders"), Record{Value: []byte("v")})

	// Act
	got := QueuePublishRequest{Queue: "orders", Record: Record{Value: []byte("v")}}.Encode()

	// Assert
	if !bytes.Equal(got, legacy) {
		t.Errorf("zero-delay encoding changed:\n got %x\nwant %x", got, legacy)
	}
}

// --- Queue bindings (ADR-0008) ---

// TestQueueBindingOpcodes_Allocated proves the three binding opcodes
// occupy the next free slots above OpQueueFlow (0x23) and never
// collide with an allocated value.
func TestQueueBindingOpcodes_Allocated(t *testing.T) {
	cases := []struct {
		op   OpCode
		want byte
		name string
	}{
		{OpQueueBind, 0x24, "OpQueueBind"},
		{OpQueueUnbind, 0x25, "OpQueueUnbind"},
		{OpQueueBindings, 0x26, "OpQueueBindings"},
	}
	for _, tc := range cases {
		if byte(tc.op) != tc.want {
			t.Errorf("%s: got 0x%02X, want 0x%02X", tc.name, byte(tc.op), tc.want)
		}
	}
}

// TestQueueBindRequest_RoundTrip covers the bind request's three
// fields, including the kind discriminator.
func TestQueueBindRequest_RoundTrip(t *testing.T) {
	// Arrange
	want := QueueBindRequest{Queue: "billing", Pattern: "orders/+", Kind: BindingKindTopic}

	// Act
	got, err := DecodeQueueBindRequest(want.Encode())

	// Assert
	if err != nil {
		t.Fatalf("DecodeQueueBindRequest: %v", err)
	}
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

// TestQueueBindRequest_DefaultKindIsDirect pins the zero value to
// `direct`, per ADR-0008 ("direct ... The default").
func TestQueueBindRequest_DefaultKindIsDirect(t *testing.T) {
	// Arrange / Act
	got, err := DecodeQueueBindRequest(QueueBindRequest{Queue: "q", Pattern: "a/b"}.Encode())

	// Assert
	if err != nil {
		t.Fatalf("DecodeQueueBindRequest: %v", err)
	}
	if got.Kind != BindingKindDirect {
		t.Errorf("Kind: got %d, want BindingKindDirect (%d)", got.Kind, BindingKindDirect)
	}
}

// TestQueueUnbindRequest_RoundTrip covers the unbind request.
func TestQueueUnbindRequest_RoundTrip(t *testing.T) {
	// Arrange
	want := QueueUnbindRequest{Queue: "billing", Pattern: "orders/created"}

	// Act
	got, err := DecodeQueueUnbindRequest(want.Encode())

	// Assert
	if err != nil {
		t.Fatalf("DecodeQueueUnbindRequest: %v", err)
	}
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

// TestQueueBindingsResponse_RoundTrip covers the introspection
// response, including the empty case (no bindings configured).
func TestQueueBindingsResponse_RoundTrip(t *testing.T) {
	cases := []struct {
		name string
		want QueueBindingsResponse
	}{
		{
			name: "empty",
			want: QueueBindingsResponse{},
		},
		{
			name: "two bindings",
			want: QueueBindingsResponse{Bindings: []BindingInfo{
				{Queue: "audit", Pattern: "orders/#", Kind: BindingKindTopic},
				{Queue: "billing", Pattern: "orders/created", Kind: BindingKindDirect},
			}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Act
			got, err := DecodeQueueBindingsResponse(tc.want.Encode())

			// Assert
			if err != nil {
				t.Fatalf("DecodeQueueBindingsResponse: %v", err)
			}
			if len(got.Bindings) != len(tc.want.Bindings) {
				t.Fatalf("Bindings: got %d, want %d", len(got.Bindings), len(tc.want.Bindings))
			}
			for i := range tc.want.Bindings {
				if got.Bindings[i] != tc.want.Bindings[i] {
					t.Errorf("Bindings[%d]: got %+v, want %+v", i, got.Bindings[i], tc.want.Bindings[i])
				}
			}
		})
	}
}

// TestQueueBindRequest_TolerantDecode upholds the wire-v1
// extensibility contract: trailing bytes from a future field must be
// ignored, not rejected.
func TestQueueBindRequest_TolerantDecode(t *testing.T) {
	// Arrange
	b := append(QueueBindRequest{Queue: "q", Pattern: "a/b", Kind: BindingKindTopic}.Encode(),
		0xde, 0xad, 0xbe, 0xef)

	// Act
	got, err := DecodeQueueBindRequest(b)

	// Assert
	if err != nil {
		t.Fatalf("DecodeQueueBindRequest with trailing bytes: %v", err)
	}
	if got.Queue != "q" || got.Pattern != "a/b" || got.Kind != BindingKindTopic {
		t.Errorf("got %+v, want q/a/b/topic", got)
	}
}

// TestQueueBindRequest_Truncated rejects a body that ends before the
// kind byte rather than silently defaulting it.
func TestQueueBindRequest_Truncated(t *testing.T) {
	// Arrange — queue + pattern strings but no kind byte.
	b := encodeString(encodeString(nil, "q"), "a/b")

	// Act
	_, err := DecodeQueueBindRequest(b)

	// Assert
	if err == nil {
		t.Fatal("got nil error, want a truncation failure")
	}
}
