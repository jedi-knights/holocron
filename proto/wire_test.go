package proto

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, OpProduce, 42, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	op, reqID, body, err := ReadFrame(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if op != OpProduce {
		t.Fatalf("opcode: got 0x%02x", byte(op))
	}
	if reqID != 42 {
		t.Fatalf("reqID: got %d, want 42", reqID)
	}
	if string(body) != "hello" {
		t.Fatalf("body: got %q", body)
	}
}

func TestProduceRequestRoundTrip(t *testing.T) {
	req := ProduceRequest{
		Topic:     "events",
		Partition: 3,
		Record: Record{
			Timestamp: 1234,
			Key:       []byte("k"),
			Value:     []byte("v"),
			Headers:   []Header{{Key: "h", Value: []byte("z")}},
		},
	}
	got, err := DecodeProduceRequest(req.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if got.Topic != req.Topic || got.Partition != req.Partition {
		t.Fatalf("metadata mismatch: %+v", got)
	}
	if !bytes.Equal(got.Record.Key, req.Record.Key) || !bytes.Equal(got.Record.Value, req.Record.Value) {
		t.Fatalf("payload mismatch: %+v", got.Record)
	}
	if len(got.Record.Headers) != 1 || got.Record.Headers[0].Key != "h" {
		t.Fatalf("headers mismatch: %+v", got.Record.Headers)
	}
}

func TestFetchResponseRoundTrip(t *testing.T) {
	resp := FetchResponse{
		Records: []Record{
			{Offset: 1, Timestamp: 100, Value: []byte("a")},
			{Offset: 2, Timestamp: 200, Value: []byte("bb")},
			{Offset: 3, Timestamp: 300, Value: []byte("ccc")},
		},
	}
	got, err := DecodeFetchResponse(resp.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Records) != 3 {
		t.Fatalf("got %d records", len(got.Records))
	}
	for i, r := range got.Records {
		if r.Offset != int64(i+1) {
			t.Errorf("record %d: offset %d", i, r.Offset)
		}
	}
}

func TestErrorResponseDecodes(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteErrorResponse(&buf, OpProduce, 7, StatusUnknownTopic, "no such topic: foo"); err != nil {
		t.Fatal(err)
	}
	reqID, _, err := ReadResponse(&buf, OpProduce)
	if reqID != 7 {
		t.Fatalf("reqID: got %d, want 7", reqID)
	}
	var pe *ProtocolError
	if !errors.As(err, &pe) {
		t.Fatalf("expected ProtocolError, got %T %v", err, err)
	}
	if pe.Status != StatusUnknownTopic {
		t.Fatalf("status: got 0x%02x", byte(pe.Status))
	}
	if pe.Message != "no such topic: foo" {
		t.Fatalf("message: %q", pe.Message)
	}
}

func TestOKResponseDecodes(t *testing.T) {
	var buf bytes.Buffer
	body := ProduceResponse{Offset: 42}.Encode()
	if err := WriteResponse(&buf, OpProduce, 99, StatusOK, body); err != nil {
		t.Fatal(err)
	}
	reqID, got, err := ReadResponse(&buf, OpProduce)
	if err != nil {
		t.Fatal(err)
	}
	if reqID != 99 {
		t.Fatalf("reqID: got %d, want 99", reqID)
	}
	resp, err := DecodeProduceResponse(got)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Offset != 42 {
		t.Fatalf("offset: got %d", resp.Offset)
	}
}

func TestReadResponseDetectsOpcodeMismatch(t *testing.T) {
	var buf bytes.Buffer
	_ = WriteResponse(&buf, OpFetch, 1, StatusOK, nil)
	_, _, err := ReadResponse(&buf, OpProduce)
	if err == nil {
		t.Fatal("expected error on opcode mismatch")
	}
}

func TestFetchResponse_LZ4RoundTrip(t *testing.T) {
	// Arrange — large compressible payload.
	repeat := bytes.Repeat([]byte("event-bus-v5-fetch-payload "), 200)
	records := make([]Record, 5)
	for i := range records {
		records[i] = Record{
			Offset: int64(i),
			Key:    []byte{byte(i)},
			Value:  append([]byte(nil), repeat...),
		}
	}

	// Act — encode with LZ4 and verify it shrinks vs codec=None.
	resp := FetchResponse{Records: records, Codec: CodecLZ4}
	encoded := resp.Encode()
	plainSize := len(FetchResponse{Records: records, Codec: CodecNone}.Encode())
	if len(encoded) >= plainSize {
		t.Fatalf("LZ4 didn't shrink: compressed=%d plain=%d", len(encoded), plainSize)
	}

	// Assert — decode round-trips every record.
	got, err := DecodeFetchResponse(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if got.Codec != CodecLZ4 {
		t.Errorf("decoded codec: got %d want CodecLZ4", got.Codec)
	}
	if len(got.Records) != len(records) {
		t.Fatalf("decoded count: got %d want %d", len(got.Records), len(records))
	}
	for i, r := range got.Records {
		if !bytes.Equal(r.Value, records[i].Value) {
			t.Errorf("record %d value diverged after LZ4 round-trip", i)
		}
	}
}

func TestFetchResponse_NoneCodecBackwardCompat(t *testing.T) {
	// Arrange — codec=None is what the v5 server picks for small
	// payloads or v5 clients that opt out.
	records := []Record{{Offset: 1, Key: []byte("k"), Value: []byte("v")}}

	// Act
	encoded := FetchResponse{Records: records, Codec: CodecNone}.Encode()
	got, err := DecodeFetchResponse(encoded)

	// Assert
	if err != nil {
		t.Fatal(err)
	}
	if got.Codec != CodecNone {
		t.Errorf("codec: got %d want CodecNone", got.Codec)
	}
	if len(got.Records) != 1 || !bytes.Equal(got.Records[0].Value, []byte("v")) {
		t.Fatalf("records: %+v", got.Records)
	}
}

func TestFetchRequest_AcceptCodecRoundTrip(t *testing.T) {
	req := FetchRequest{
		Topic:       "events",
		Partition:   3,
		FromOffset:  42,
		MaxRecords:  64,
		MaxWaitMs:   100,
		AcceptCodec: CodecLZ4,
	}
	got, err := DecodeFetchRequest(req.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if got.AcceptCodec != CodecLZ4 {
		t.Errorf("AcceptCodec: got %d want CodecLZ4", got.AcceptCodec)
	}
	if got.FromOffset != 42 || got.MaxRecords != 64 {
		t.Errorf("scalar fields diverged: %+v", got)
	}
}

func TestProduceBatchRequest_LZ4RoundTrip(t *testing.T) {
	// Arrange: a batch of 5 highly-compressible records.
	repeat := bytes.Repeat([]byte("hello holocron "), 200)
	records := make([]Record, 5)
	for i := range records {
		records[i] = Record{
			Key:   []byte{byte(i)},
			Value: append([]byte(nil), repeat...),
		}
	}
	req := ProduceBatchRequest{
		Topic:     "events",
		Partition: 3,
		Codec:     CodecLZ4,
		Records:   records,
	}

	// Act
	encoded := req.Encode()

	// Assert: compressed size is materially smaller than the
	// uncompressed body would be.
	uncompressedReq := req
	uncompressedReq.Codec = CodecNone
	uncompressedSize := len(uncompressedReq.Encode())
	if len(encoded) >= uncompressedSize {
		t.Fatalf("LZ4 didn't shrink: compressed=%d uncompressed=%d", len(encoded), uncompressedSize)
	}

	got, err := DecodeProduceBatchRequest(encoded)
	if err != nil {
		t.Fatal(err)
	}

	if got.Codec != CodecLZ4 {
		t.Errorf("codec round-trip: got 0x%02x want 0x%02x", byte(got.Codec), byte(CodecLZ4))
	}
	if len(got.Records) != len(records) {
		t.Fatalf("decoded %d records, want %d", len(got.Records), len(records))
	}
	for i, r := range got.Records {
		if !bytes.Equal(r.Value, records[i].Value) {
			t.Errorf("record %d: value mismatch after compress/decompress", i)
		}
	}
}

func TestProduceBatchRequest_NoCodecRoundTrip(t *testing.T) {
	req := ProduceBatchRequest{
		Topic:     "t",
		Partition: 0,
		Codec:     CodecNone,
		Records: []Record{
			{Key: []byte("k"), Value: []byte("v")},
		},
	}
	got, err := DecodeProduceBatchRequest(req.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if got.Codec != CodecNone {
		t.Errorf("codec: got 0x%02x", byte(got.Codec))
	}
	if len(got.Records) != 1 || !bytes.Equal(got.Records[0].Value, []byte("v")) {
		t.Fatalf("record mismatch: %+v", got.Records)
	}
}

func TestFetchResponse_FramedRecordRoundTrip(t *testing.T) {
	// Arrange
	resp := FetchResponse{
		Records: []Record{
			{Offset: 1, Timestamp: 100, Key: []byte("k1"), Value: []byte("v1")},
			{Offset: 2, Timestamp: 200, Key: []byte("k2"), Value: []byte("v2"),
				Headers: []Header{{Key: "trace", Value: []byte("abc")}}},
		},
	}

	// Act
	encoded := resp.Encode()
	got, err := DecodeFetchResponse(encoded)

	// Assert
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Records) != 2 {
		t.Fatalf("got %d records, want 2", len(got.Records))
	}
	for i, r := range got.Records {
		if r.Offset != resp.Records[i].Offset || !bytes.Equal(r.Value, resp.Records[i].Value) {
			t.Errorf("record %d round-trip mismatch: %+v vs %+v", i, r, resp.Records[i])
		}
	}
}

func TestFetchResponse_FramedRecordDetectsCRCError(t *testing.T) {
	// Arrange
	resp := FetchResponse{
		Records: []Record{{Offset: 1, Value: []byte("hello")}},
	}
	encoded := resp.Encode()

	// Act: corrupt a byte in the body. Layout is [count u32][bodyLen u32][body][crc u32].
	encoded[10] ^= 0xff

	// Assert
	_, err := DecodeFetchResponse(encoded)
	if err == nil {
		t.Fatal("expected CRC error on corrupted FetchResponse, got nil")
	}
}

func TestIsStatus(t *testing.T) {
	pe := &ProtocolError{Status: StatusUnknownTopic, Message: "x"}
	if !IsStatus(pe, StatusUnknownTopic) {
		t.Fatal("IsStatus returned false")
	}
	if IsStatus(pe, StatusOK) {
		t.Fatal("IsStatus matched wrong status")
	}
}

func TestCreateTopicRequestRoundTrip_CarriesCompactedFlag(t *testing.T) {
	// Arrange / Act / Assert: Encode then Decode preserves Compacted
	// in both polarities.
	for _, compacted := range []bool{false, true} {
		req := CreateTopicRequest{
			Name:           "kv.config",
			PartitionCount: 4,
			RetentionMs:    123,
			SegmentBytes:   4096,
			Compacted:      compacted,
		}
		got, err := DecodeCreateTopicRequest(req.Encode())
		if err != nil {
			t.Fatalf("decode (compacted=%v): %v", compacted, err)
		}
		if got != req {
			t.Errorf("round-trip (compacted=%v) = %+v, want %+v", compacted, got, req)
		}
	}
}

func TestWireVersion_IsTwelve(t *testing.T) {
	// Wire v12 adds queue-model opcodes (OpQueueCreate/Consume/Ack/
	// Nack). v11 clients continue to work via MinSupportedWireVersion
	// = 11 — see questions-answered.md Q6 for the compat decision.
	if WireVersion != 12 {
		t.Errorf("WireVersion: got %d, want 12", WireVersion)
	}
	if MinSupportedWireVersion != 11 {
		t.Errorf("MinSupportedWireVersion: got %d, want 11", MinSupportedWireVersion)
	}
}

func TestCredentialKind_Constants(t *testing.T) {
	// The numeric values are wire-stable: PR 1 (broker/internal/auth)
	// chose the same encoding so the server-side conversion is a
	// no-op cast. Changing these breaks the auth package's contract.
	cases := []struct {
		name string
		got  CredentialKind
		want uint8
	}{
		{"None", CredentialNone, 0},
		{"APIKey", CredentialAPIKey, 1},
		{"JWT", CredentialJWT, 2},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if uint8(c.got) != c.want {
				t.Errorf("got %d, want %d", c.got, c.want)
			}
		})
	}
}

func TestHandshakeRequest_RoundTripJWT(t *testing.T) {
	// Arrange
	req := HandshakeRequest{
		Version:        WireVersion,
		Credential:     []byte("eyJhbGciOiJFZERTQSJ9.eyJzdWIiOiJhbGljZSJ9.signature"),
		CredentialKind: CredentialJWT,
	}

	// Act
	got, err := DecodeHandshakeRequest(req.Encode())
	if err != nil {
		t.Fatalf("DecodeHandshakeRequest: %v", err)
	}

	// Assert
	if got.Version != req.Version {
		t.Errorf("Version: got %d, want %d", got.Version, req.Version)
	}
	if got.CredentialKind != CredentialJWT {
		t.Errorf("CredentialKind: got %d, want CredentialJWT", got.CredentialKind)
	}
	if !bytes.Equal(got.Credential, req.Credential) {
		t.Errorf("Credential: got %q, want %q", got.Credential, req.Credential)
	}
}

func TestHandshakeRequest_RoundTripAPIKey(t *testing.T) {
	// Arrange
	req := HandshakeRequest{
		Version:        WireVersion,
		Credential:     []byte("legacy-api-key-value"),
		CredentialKind: CredentialAPIKey,
	}

	// Act
	got, err := DecodeHandshakeRequest(req.Encode())
	if err != nil {
		t.Fatalf("DecodeHandshakeRequest: %v", err)
	}

	// Assert
	if got.CredentialKind != CredentialAPIKey {
		t.Errorf("CredentialKind: got %d, want CredentialAPIKey", got.CredentialKind)
	}
	if string(got.Credential) != "legacy-api-key-value" {
		t.Errorf("Credential: got %q", got.Credential)
	}
}

func TestHandshakeRequest_RoundTripNone(t *testing.T) {
	// Arrange: anonymous handshake — no credential.
	req := HandshakeRequest{Version: WireVersion}

	// Act
	got, err := DecodeHandshakeRequest(req.Encode())
	if err != nil {
		t.Fatalf("DecodeHandshakeRequest: %v", err)
	}

	// Assert
	if got.CredentialKind != CredentialNone {
		t.Errorf("CredentialKind: got %d, want CredentialNone", got.CredentialKind)
	}
	if len(got.Credential) != 0 {
		t.Errorf("Credential: got %q, want empty", got.Credential)
	}
}

func TestDecodeHandshakeRequest_RejectsTruncated(t *testing.T) {
	// Arrange / Act / Assert: empty buffer cannot carry even the
	// version byte.
	if _, err := DecodeHandshakeRequest(nil); err == nil {
		t.Fatal("expected error for empty handshake buffer")
	}
}

// --- clientID on the handshake -----------------------------------------
//
// clientID is an optional, advisory, client-asserted label carried as a
// trailing field on HandshakeRequest. It is never an authorization
// input — the trustworthy identity is the Principal derived from the
// credential. The tests below pin the three properties the wire-v1
// freeze depends on: round-trip, byte-identity when empty, and
// tolerant decoding of anything unparseable in the trailing region.

func TestHandshakeRequest_RoundTripClientID(t *testing.T) {
	// Arrange
	req := HandshakeRequest{
		Version:        WireVersion,
		Credential:     []byte("example-api-key"),
		CredentialKind: CredentialAPIKey,
		ClientID:       "orders-ingest-7",
	}

	// Act
	got, err := DecodeHandshakeRequest(req.Encode())
	if err != nil {
		t.Fatalf("DecodeHandshakeRequest: %v", err)
	}

	// Assert
	if got.ClientID != "orders-ingest-7" {
		t.Errorf("ClientID: got %q, want %q", got.ClientID, "orders-ingest-7")
	}
	if !bytes.Equal(got.Credential, req.Credential) {
		t.Errorf("Credential: got %q, want %q", got.Credential, req.Credential)
	}
	if got.CredentialKind != CredentialAPIKey {
		t.Errorf("CredentialKind: got %d, want CredentialAPIKey", got.CredentialKind)
	}
}

func TestHandshakeRequest_EmptyClientIDIsByteIdenticalToV1(t *testing.T) {
	// Arrange: the canonical wire-v1 fixture from
	// docs/wire-v1-fixtures.json — version 12, API-key credential
	// "example-api-key". Every sibling SDK has this exact byte string
	// captured as an expectation, so an empty ClientID MUST NOT append
	// anything.
	const goldenHex = "0c010000000f6578616d706c652d6170692d6b6579"
	req := HandshakeRequest{
		Version:        12,
		Credential:     []byte("example-api-key"),
		CredentialKind: CredentialAPIKey,
	}

	// Act
	got := hex.EncodeToString(req.Encode())

	// Assert
	if got != goldenHex {
		t.Errorf("Encode with empty ClientID changed the v1 byte stream:\n got %s\nwant %s", got, goldenHex)
	}
}

func TestDecodeHandshakeRequest_UnparseableTrailerYieldsNoClientID(t *testing.T) {
	// Arrange: a future SDK appends some *other* trailing field. The
	// broker must read it as "no client ID" rather than refusing the
	// connection — wire v1 promises trailing bytes are ignored, and
	// clientID is advisory, so failing closed here would break
	// forward compatibility for every client.
	base := HandshakeRequest{
		Version:        WireVersion,
		Credential:     []byte("k"),
		CredentialKind: CredentialAPIKey,
	}.Encode()
	trailer := []byte{0xde, 0xad, 0xbe, 0xef, 0x01, 0x02}

	// Act
	got, err := DecodeHandshakeRequest(append(base, trailer...))

	// Assert
	if err != nil {
		t.Fatalf("unparseable trailer must not fail the handshake: %v", err)
	}
	if got.ClientID != "" {
		t.Errorf("ClientID: got %q, want empty", got.ClientID)
	}
	if got.CredentialKind != CredentialAPIKey {
		t.Errorf("CredentialKind: got %d, want CredentialAPIKey", got.CredentialKind)
	}
}

func TestDecodeHandshakeRequest_ClientIDLengthBoundary(t *testing.T) {
	tests := []struct {
		name string
		n    int
		want bool // whether the ClientID survives decoding
	}{
		{name: "one below cap", n: MaxClientIDLen - 1, want: true},
		{name: "exactly at cap", n: MaxClientIDLen, want: true},
		{name: "one above cap", n: MaxClientIDLen + 1, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Arrange
			id := strings.Repeat("c", tt.n)
			req := HandshakeRequest{
				Version:        WireVersion,
				Credential:     []byte("k"),
				CredentialKind: CredentialAPIKey,
				ClientID:       id,
			}

			// Act
			got, err := DecodeHandshakeRequest(req.Encode())

			// Assert
			if err != nil {
				t.Fatalf("over-long ClientID must not fail the handshake: %v", err)
			}
			if tt.want && got.ClientID != id {
				t.Errorf("ClientID: got %d bytes, want %d", len(got.ClientID), tt.n)
			}
			if !tt.want && got.ClientID != "" {
				t.Errorf("ClientID: got %d bytes, want it dropped", len(got.ClientID))
			}
		})
	}
}

// A grouped delivery must tell the consumer which group it belongs to.
// The group cannot be read back off the record's headers (the queue WAL
// does not persist them), so it rides as its own elided trailer —
// absent and byte-identical to the pre-affinity encoding when empty.
func TestQueueConsumeResponse_MessageGroupTrailer(t *testing.T) {
	// Arrange
	base := QueueConsumeResponse{
		HasMessage:          true,
		DeliveryID:          7,
		DeliveryCount:       2,
		DeadlineAtUnixNanos: 1234,
		Record:              Record{Value: []byte("v")},
	}
	grouped := base
	grouped.MessageGroup = "orders-42"

	// Act
	baseWire := base.Encode()
	groupedWire := grouped.Encode()
	gotBase, errBase := DecodeQueueConsumeResponse(baseWire)
	gotGrouped, errGrouped := DecodeQueueConsumeResponse(groupedWire)

	// Assert
	if errBase != nil || errGrouped != nil {
		t.Fatalf("Decode: base=%v grouped=%v", errBase, errGrouped)
	}
	if gotBase.MessageGroup != "" {
		t.Errorf("ungrouped MessageGroup = %q, want empty", gotBase.MessageGroup)
	}
	if gotGrouped.MessageGroup != "orders-42" {
		t.Errorf("MessageGroup = %q, want %q", gotGrouped.MessageGroup, "orders-42")
	}
	if !bytes.HasPrefix(groupedWire, baseWire) {
		t.Error("grouped encoding is not the base encoding plus a trailer; the trailer is not append-only")
	}
	if len(baseWire) != len(groupedWire)-len("orders-42")-4 {
		t.Errorf("empty MessageGroup is not elided: base=%d grouped=%d", len(baseWire), len(groupedWire))
	}
}
