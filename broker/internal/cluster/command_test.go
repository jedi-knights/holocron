package cluster

import (
	"bytes"
	"testing"

	"github.com/jedi-knights/holocron/proto"
)

func TestEncodeDecodeAppendRoundTrip(t *testing.T) {
	cmd := AppendCommand{
		Topic:     "events",
		Partition: 3,
		Offset:    42,
		Record: proto.Record{
			Timestamp: 1234,
			Key:       []byte("k"),
			Value:     []byte("payload"),
			Headers:   []proto.Header{{Key: "h", Value: []byte("v")}},
		},
	}
	enc := EncodeAppend(cmd)
	kind, body, err := Decode(enc)
	if err != nil {
		t.Fatal(err)
	}
	if kind != CmdAppend {
		t.Fatalf("kind: got 0x%02x, want CmdAppend", byte(kind))
	}
	got, err := DecodeAppend(body)
	if err != nil {
		t.Fatal(err)
	}
	if got.Topic != cmd.Topic || got.Partition != cmd.Partition {
		t.Fatalf("metadata mismatch: %+v", got)
	}
	if got.Offset != cmd.Offset {
		t.Errorf("Offset round-trip: got %d, want %d", got.Offset, cmd.Offset)
	}
	if !bytes.Equal(got.Record.Key, cmd.Record.Key) || !bytes.Equal(got.Record.Value, cmd.Record.Value) {
		t.Fatalf("record mismatch: %+v", got.Record)
	}
}

// TestEncodeAppend_ZeroOffsetIsValid proves the Offset field's zero
// value round-trips cleanly. Until milestone 2 wires the leader-side
// stamping, every command encoded by the broker carries Offset=0
// and the FSM ignores it — so the zero value must not corrupt the
// rest of the layout.
func TestEncodeAppend_ZeroOffsetIsValid(t *testing.T) {
	cmd := AppendCommand{
		Topic:     "events",
		Partition: 0,
		Offset:    0,
		Record:    proto.Record{Value: []byte("v")},
	}
	enc := EncodeAppend(cmd)
	_, body, err := Decode(enc)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeAppend(body)
	if err != nil {
		t.Fatal(err)
	}
	if got.Offset != 0 {
		t.Errorf("Offset: got %d, want 0", got.Offset)
	}
	if !bytes.Equal(got.Record.Value, []byte("v")) {
		t.Errorf("record value: got %q, want v", got.Record.Value)
	}
}

func TestEncodeDecodeCreateTopicRoundTrip(t *testing.T) {
	cmd := CreateTopicCommand{
		Name:           "orders",
		PartitionCount: 8,
		RetentionMs:    3600000,
		SegmentBytes:   1 << 28,
	}
	enc := EncodeCreateTopic(cmd)
	kind, body, err := Decode(enc)
	if err != nil {
		t.Fatal(err)
	}
	if kind != CmdCreateTopic {
		t.Fatalf("kind: got 0x%02x, want CmdCreateTopic", byte(kind))
	}
	got, err := DecodeCreateTopic(body)
	if err != nil {
		t.Fatal(err)
	}
	if got != cmd {
		t.Fatalf("got %+v, want %+v", got, cmd)
	}
}

func TestDecodeRejectsEmpty(t *testing.T) {
	if _, _, err := Decode(nil); err == nil {
		t.Fatal("expected error on empty input")
	}
}

// TestEncodeDecodeAppendBatchRoundTrip proves N records survive the
// cluster-log encoding without reordering or data loss. The point of
// CmdAppendBatch is one Raft log entry per PublishBatch RPC (see #233)
// — if encoding corrupts the batch, we'd rather fail here than have
// a follower diverge silently.
func TestEncodeDecodeAppendBatchRoundTrip(t *testing.T) {
	cmd := AppendBatchCommand{
		Topic:      "events",
		Partition:  3,
		BaseOffset: 42,
		Records: []proto.Record{
			{Timestamp: 1234, Key: []byte("k0"), Value: []byte("v0"), Headers: []proto.Header{{Key: "h", Value: []byte("hv")}}},
			{Timestamp: 1235, Key: []byte("k1"), Value: []byte("v1")},
			{Timestamp: 1236, Key: nil, Value: []byte("v2-no-key")},
		},
	}
	enc := EncodeAppendBatch(cmd)
	kind, body, err := Decode(enc)
	if err != nil {
		t.Fatal(err)
	}
	if kind != CmdAppendBatch {
		t.Fatalf("kind: got 0x%02x, want CmdAppendBatch (0x%02x)", byte(kind), byte(CmdAppendBatch))
	}
	got, err := DecodeAppendBatch(body)
	if err != nil {
		t.Fatal(err)
	}
	if got.Topic != cmd.Topic || got.Partition != cmd.Partition {
		t.Fatalf("metadata mismatch: got %+v, want %+v", got, cmd)
	}
	if got.BaseOffset != cmd.BaseOffset {
		t.Errorf("BaseOffset: got %d, want %d", got.BaseOffset, cmd.BaseOffset)
	}
	if len(got.Records) != len(cmd.Records) {
		t.Fatalf("record count: got %d, want %d", len(got.Records), len(cmd.Records))
	}
	for i := range cmd.Records {
		if !bytes.Equal(got.Records[i].Value, cmd.Records[i].Value) {
			t.Errorf("records[%d].Value: got %q, want %q", i, got.Records[i].Value, cmd.Records[i].Value)
		}
		if !bytes.Equal(got.Records[i].Key, cmd.Records[i].Key) {
			t.Errorf("records[%d].Key: got %q, want %q", i, got.Records[i].Key, cmd.Records[i].Key)
		}
		if got.Records[i].Timestamp != cmd.Records[i].Timestamp {
			t.Errorf("records[%d].Timestamp: got %d, want %d", i, got.Records[i].Timestamp, cmd.Records[i].Timestamp)
		}
	}
}

// TestEncodeAppendBatch_EmptyRecordsIsValid guards against the easy
// footgun of a batch command that encodes record count but no records.
// Zero-record batches are not normally produced by the server (see
// handleProduceBatch's early return), but the encoding must not
// corrupt the format if a future caller passes one.
func TestEncodeAppendBatch_EmptyRecordsIsValid(t *testing.T) {
	cmd := AppendBatchCommand{Topic: "t", Partition: 0, BaseOffset: OffsetUnstamped, Records: nil}
	enc := EncodeAppendBatch(cmd)
	_, body, err := Decode(enc)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeAppendBatch(body)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Records) != 0 {
		t.Errorf("records: got %d, want 0", len(got.Records))
	}
	if got.Topic != "t" || got.Partition != 0 || got.BaseOffset != OffsetUnstamped {
		t.Errorf("metadata: got %+v", got)
	}
}
