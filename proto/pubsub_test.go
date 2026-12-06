package proto

import (
	"bytes"
	"testing"
)

// TestPubSubPublishRequest_RoundTrip covers topic + payload.
func TestPubSubPublishRequest_RoundTrip(t *testing.T) {
	// Arrange
	req := PubSubPublishRequest{
		Topic:   "sensors/kitchen/temperature",
		Payload: []byte("23.5C"),
	}

	// Act
	got, err := DecodePubSubPublishRequest(req.Encode())
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}

	// Assert
	if got.Topic != req.Topic {
		t.Errorf("Topic: got %q, want %q", got.Topic, req.Topic)
	}
	if !bytes.Equal(got.Payload, req.Payload) {
		t.Errorf("Payload: got %q, want %q", got.Payload, req.Payload)
	}
}

// TestPubSubPublishRequest_EmptyPayload ensures a payload-less
// notification (common for event-fired topics) encodes cleanly.
func TestPubSubPublishRequest_EmptyPayload(t *testing.T) {
	// Arrange
	req := PubSubPublishRequest{Topic: "ping", Payload: nil}

	// Act
	got, err := DecodePubSubPublishRequest(req.Encode())
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}

	// Assert
	if got.Topic != req.Topic {
		t.Errorf("Topic: got %q, want %q", got.Topic, req.Topic)
	}
	if len(got.Payload) != 0 {
		t.Errorf("Payload: got %d bytes, want 0", len(got.Payload))
	}
}

// TestPubSubPublishResponse_RoundTrip exercises the fan-out counter.
func TestPubSubPublishResponse_RoundTrip(t *testing.T) {
	// Arrange / Act / Assert — nonzero.
	resp := PubSubPublishResponse{Delivered: 42}
	got, err := DecodePubSubPublishResponse(resp.Encode())
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got != resp {
		t.Errorf("round-trip: got %+v, want %+v", got, resp)
	}
	// Zero.
	zero, err := DecodePubSubPublishResponse(PubSubPublishResponse{}.Encode())
	if err != nil {
		t.Fatalf("Decode zero: %v", err)
	}
	if zero.Delivered != 0 {
		t.Errorf("zero Delivered: got %d, want 0", zero.Delivered)
	}
}

// TestPubSubSubscribeRequest_RoundTrip covers the subscription ID
// + filter pair.
func TestPubSubSubscribeRequest_RoundTrip(t *testing.T) {
	// Arrange
	req := PubSubSubscribeRequest{
		SubscriptionID: 1234567890,
		Filter:         "sensors/+/temperature",
	}

	// Act
	got, err := DecodePubSubSubscribeRequest(req.Encode())
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}

	// Assert
	if got != req {
		t.Errorf("round-trip: got %+v, want %+v", got, req)
	}
}

// TestPubSubSubscribeRequest_UniversalFilter covers the '#'-alone
// case — the universal filter.
func TestPubSubSubscribeRequest_UniversalFilter(t *testing.T) {
	// Arrange
	req := PubSubSubscribeRequest{SubscriptionID: 1, Filter: "#"}

	// Act
	got, err := DecodePubSubSubscribeRequest(req.Encode())
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}

	// Assert
	if got != req {
		t.Errorf("round-trip: got %+v, want %+v", got, req)
	}
}

// TestPubSubUnsubscribeRequest_RoundTrip + TestPubSubPublish_Errors
// cover the small single-field types + truncation guards.
func TestPubSubUnsubscribeRequest_RoundTrip(t *testing.T) {
	req := PubSubUnsubscribeRequest{SubscriptionID: 987654321}
	got, err := DecodePubSubUnsubscribeRequest(req.Encode())
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got != req {
		t.Errorf("round-trip: got %+v, want %+v", got, req)
	}
}

// TestDecodePubSub_RejectsTruncated covers short-buffer paths.
func TestDecodePubSub_RejectsTruncated(t *testing.T) {
	// publish response: needs 4 bytes.
	if _, err := DecodePubSubPublishResponse(nil); err == nil {
		t.Error("PubSubPublishResponse: expected error for empty buffer")
	}
	// subscribe: needs 8 bytes for the ID plus a string header.
	if _, err := DecodePubSubSubscribeRequest(nil); err == nil {
		t.Error("PubSubSubscribeRequest: expected error for empty buffer")
	}
	if _, err := DecodePubSubSubscribeRequest([]byte{1, 2, 3, 4, 5, 6, 7}); err == nil {
		t.Error("PubSubSubscribeRequest: expected error for truncated ID")
	}
	// unsubscribe: needs 8 bytes.
	if _, err := DecodePubSubUnsubscribeRequest(nil); err == nil {
		t.Error("PubSubUnsubscribeRequest: expected error for empty buffer")
	}
	if _, err := DecodePubSubUnsubscribeRequest([]byte{1, 2, 3}); err == nil {
		t.Error("PubSubUnsubscribeRequest: expected error for truncated buffer")
	}
}

// TestPubSubOpcodes_Allocated pins the byte values to the documented
// StableAPIVersion = 1 mapping. Any change here is a wire-level
// break.
func TestPubSubOpcodes_Allocated(t *testing.T) {
	cases := []struct {
		got  OpCode
		want uint8
		name string
	}{
		{OpPubSubPublish, 0x1F, "OpPubSubPublish"},
		{OpPubSubSubscribe, 0x20, "OpPubSubSubscribe"},
		{OpPubSubUnsubscribe, 0x21, "OpPubSubUnsubscribe"},
	}
	for _, c := range cases {
		if uint8(c.got) != c.want {
			t.Errorf("%s: got 0x%02x, want 0x%02x", c.name, uint8(c.got), c.want)
		}
	}
}
