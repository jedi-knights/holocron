package proto

import (
	"bytes"
	"testing"
)

// The wire-v1 extensibility contract: every Decode function must
// tolerate trailing bytes beyond the known fields and return the same
// struct it would have returned for the stripped-down input. A
// future broker that adds fields at the end of a Request/Response
// must not break an older client's decoder.
//
// Each case encodes a known struct, appends 16 arbitrary trailing
// bytes (simulating future-field extension), decodes, and asserts
// equality against the original.

func TestWireV1_Extensibility_TrailingBytesIgnored(t *testing.T) {
	trailer := []byte{
		0xde, 0xad, 0xbe, 0xef, 0xca, 0xfe, 0xba, 0xbe,
		0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
	}

	type roundTrip struct {
		name    string
		encode  func() []byte
		decode  func([]byte) error // returns decode error; test fails if non-nil
		rematch func([]byte) bool  // verifies the decoded value equals the original
	}

	cases := []roundTrip{
		{
			name: "HandshakeRequest",
			encode: func() []byte {
				return HandshakeRequest{Version: 10, Credential: []byte("abc"), CredentialKind: 1}.Encode()
			},
			decode: func(b []byte) error {
				_, err := DecodeHandshakeRequest(b)
				return err
			},
			rematch: func(b []byte) bool {
				got, err := DecodeHandshakeRequest(b)
				return err == nil && got.Version == 10 && bytes.Equal(got.Credential, []byte("abc")) && got.CredentialKind == 1
			},
		},
		{
			name: "ProduceRequest",
			encode: func() []byte {
				return ProduceRequest{
					Topic:     "events",
					Partition: 3,
					Record:    Record{Key: []byte("k"), Value: []byte("v")},
				}.Encode()
			},
			decode: func(b []byte) error {
				_, err := DecodeProduceRequest(b)
				return err
			},
			rematch: func(b []byte) bool {
				got, err := DecodeProduceRequest(b)
				return err == nil && got.Topic == "events" && got.Partition == 3 &&
					bytes.Equal(got.Record.Key, []byte("k")) && bytes.Equal(got.Record.Value, []byte("v"))
			},
		},
		{
			name: "ProduceResponse",
			encode: func() []byte {
				return ProduceResponse{Offset: 42}.Encode()
			},
			decode: func(b []byte) error {
				_, err := DecodeProduceResponse(b)
				return err
			},
			rematch: func(b []byte) bool {
				got, err := DecodeProduceResponse(b)
				return err == nil && got.Offset == 42
			},
		},
		{
			name: "FetchRequest",
			encode: func() []byte {
				return FetchRequest{
					Topic: "events", Partition: 1, FromOffset: 7,
					MaxRecords: 32, MaxWaitMs: 500, AcceptCodec: CodecLZ4,
				}.Encode()
			},
			decode: func(b []byte) error {
				_, err := DecodeFetchRequest(b)
				return err
			},
			rematch: func(b []byte) bool {
				got, err := DecodeFetchRequest(b)
				return err == nil && got.Topic == "events" && got.Partition == 1 &&
					got.FromOffset == 7 && got.MaxRecords == 32 && got.MaxWaitMs == 500 &&
					got.AcceptCodec == CodecLZ4
			},
		},
		{
			name: "CreateTopicRequest",
			encode: func() []byte {
				return CreateTopicRequest{
					Name: "kv.config", PartitionCount: 4,
					RetentionMs: 123, SegmentBytes: 4096, Compacted: true,
				}.Encode()
			},
			decode: func(b []byte) error {
				_, err := DecodeCreateTopicRequest(b)
				return err
			},
			rematch: func(b []byte) bool {
				got, err := DecodeCreateTopicRequest(b)
				return err == nil && got.Name == "kv.config" && got.PartitionCount == 4 &&
					got.RetentionMs == 123 && got.SegmentBytes == 4096 && got.Compacted
			},
		},
		{
			name: "HighWaterRequest",
			encode: func() []byte {
				return HighWaterRequest{Topic: "events", Partition: 2}.Encode()
			},
			decode: func(b []byte) error {
				_, err := DecodeHighWaterRequest(b)
				return err
			},
			rematch: func(b []byte) bool {
				got, err := DecodeHighWaterRequest(b)
				return err == nil && got.Topic == "events" && got.Partition == 2
			},
		},
		{
			name: "HighWaterResponse",
			encode: func() []byte {
				return HighWaterResponse{HighWater: 1000}.Encode()
			},
			decode: func(b []byte) error {
				_, err := DecodeHighWaterResponse(b)
				return err
			},
			rematch: func(b []byte) bool {
				got, err := DecodeHighWaterResponse(b)
				return err == nil && got.HighWater == 1000
			},
		},
		{
			name: "MetadataRequest",
			encode: func() []byte {
				return MetadataRequest{Topic: "events"}.Encode()
			},
			decode: func(b []byte) error {
				_, err := DecodeMetadataRequest(b)
				return err
			},
			rematch: func(b []byte) bool {
				got, err := DecodeMetadataRequest(b)
				return err == nil && got.Topic == "events"
			},
		},
		{
			name: "MetadataResponse",
			encode: func() []byte {
				return MetadataResponse{PartitionCount: 7}.Encode()
			},
			decode: func(b []byte) error {
				_, err := DecodeMetadataResponse(b)
				return err
			},
			rematch: func(b []byte) bool {
				got, err := DecodeMetadataResponse(b)
				return err == nil && got.PartitionCount == 7
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Arrange
			base := tc.encode()
			extended := append(append([]byte{}, base...), trailer...)

			// Act / Assert
			if err := tc.decode(extended); err != nil {
				t.Fatalf("decode with trailing bytes: %v", err)
			}
			if !tc.rematch(extended) {
				t.Fatal("decoded value from extended bytes does not match original")
			}
			// And decoding the stripped-down (base) form still works
			// — the baseline the trailer test is extending.
			if err := tc.decode(base); err != nil {
				t.Fatalf("decode without trailing bytes: %v", err)
			}
		})
	}
}
