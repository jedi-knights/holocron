// Command wire-capture emits canonical representations of every
// wire-v1 request/response type for SDK authors to cross-check
// against.
//
// Two formats, selected with --format:
//
//	--format=markdown (default) — docs/wire-v1-examples.md
//	    Human-readable prose + hex dumps per type.
//
//	--format=json — docs/wire-v1-fixtures.json
//	    Machine-readable fixtures for SDK test suites. Each entry
//	    pairs the struct (as a JSON map, with []byte fields base64-
//	    encoded under a _b64 suffix) with the hex of its encoded
//	    bytes. Field keys use Go struct names so cross-referencing
//	    proto/wire.go is direct.
//
// Regenerate both (CI drift check runs this and compares against the
// committed files):
//
//	go run ./scripts/wire-capture --format=markdown > docs/wire-v1-examples.md
//	go run ./scripts/wire-capture --format=json     > docs/wire-v1-fixtures.json
package main

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/jedi-knights/holocron/proto"
)

type example struct {
	name   string
	about  string
	bytes  []byte
	fields map[string]any // JSON-friendly view of the source struct
}

func main() {
	format := flag.String("format", "markdown", "output format: markdown | json")
	flag.Parse()

	examples := buildExamples()

	switch *format {
	case "markdown":
		writeMarkdown(os.Stdout, examples)
	case "json":
		writeJSON(os.Stdout, examples)
	default:
		fmt.Fprintf(os.Stderr, "unknown format %q (want markdown|json)\n", *format)
		os.Exit(2)
	}
}

func buildExamples() []example {
	return []example{
		{
			name:  "HandshakeRequest",
			about: "Client identifies itself with an API-key credential at connection open.",
			bytes: proto.HandshakeRequest{
				Version:        proto.WireVersion,
				CredentialKind: proto.CredentialAPIKey,
				Credential:     []byte("example-api-key"),
			}.Encode(),
			fields: map[string]any{
				"Version":        int(proto.WireVersion),
				"CredentialKind": int(proto.CredentialAPIKey),
				"Credential_b64": base64.StdEncoding.EncodeToString([]byte("example-api-key")),
			},
		},
		{
			name:  "HandshakeRequest+ClientID",
			about: "Same handshake carrying the optional trailing clientID. Omitted when empty, so the entry above is byte-identical to a pre-clientID client.",
			bytes: proto.HandshakeRequest{
				Version:        proto.WireVersion,
				CredentialKind: proto.CredentialAPIKey,
				Credential:     []byte("example-api-key"),
				ClientID:       "orders-ingest-7",
			}.Encode(),
			fields: map[string]any{
				"Version":        int(proto.WireVersion),
				"CredentialKind": int(proto.CredentialAPIKey),
				"Credential_b64": base64.StdEncoding.EncodeToString([]byte("example-api-key")),
				"ClientID":       "orders-ingest-7",
			},
		},
		{
			name:  "ProduceRequest",
			about: "Single record append to topic \"events\", partition 0.",
			bytes: proto.ProduceRequest{
				Topic:     "events",
				Partition: 0,
				Record:    proto.Record{Key: []byte("k"), Value: []byte("hello")},
			}.Encode(),
			fields: map[string]any{
				"Topic":     "events",
				"Partition": 0,
				"Record": map[string]any{
					"Offset":     0,
					"Timestamp":  0,
					"Key_b64":    base64.StdEncoding.EncodeToString([]byte("k")),
					"Value_b64":  base64.StdEncoding.EncodeToString([]byte("hello")),
					"HeaderKeys": []any{}, // placeholder — no headers in this example
				},
			},
		},
		{
			name:  "ProduceResponse",
			about: "Broker acknowledges offset 42.",
			bytes: proto.ProduceResponse{Offset: 42}.Encode(),
			fields: map[string]any{
				"Offset": 42,
			},
		},
		{
			name:  "FetchRequest",
			about: "Long-poll read from topic \"events\", partition 0, starting at offset 100, cap 32 records, 500 ms wait, LZ4 accepted.",
			bytes: proto.FetchRequest{
				Topic:       "events",
				Partition:   0,
				FromOffset:  100,
				MaxRecords:  32,
				MaxWaitMs:   500,
				AcceptCodec: proto.CodecLZ4,
			}.Encode(),
			fields: map[string]any{
				"Topic":       "events",
				"Partition":   0,
				"FromOffset":  100,
				"MaxRecords":  32,
				"MaxWaitMs":   500,
				"AcceptCodec": int(proto.CodecLZ4),
			},
		},
		{
			name:  "CreateTopicRequest",
			about: "Register a compacted topic \"kv.config\", 4 partitions, forever retention, 4 KiB segments.",
			bytes: proto.CreateTopicRequest{
				Name:           "kv.config",
				PartitionCount: 4,
				RetentionMs:    0,
				SegmentBytes:   4096,
				Compacted:      true,
			}.Encode(),
			fields: map[string]any{
				"Name":           "kv.config",
				"PartitionCount": 4,
				"RetentionMs":    0,
				"SegmentBytes":   4096,
				"Compacted":      true,
			},
		},
		{
			name:  "HighWaterRequest",
			about: "Ask for the next-to-append offset of topic \"events\", partition 2.",
			bytes: proto.HighWaterRequest{Topic: "events", Partition: 2}.Encode(),
			fields: map[string]any{
				"Topic":     "events",
				"Partition": 2,
			},
		},
		{
			name:  "HighWaterResponse",
			about: "Broker reports high-water = 1000.",
			bytes: proto.HighWaterResponse{HighWater: 1000}.Encode(),
			fields: map[string]any{
				"HighWater": 1000,
			},
		},
		{
			name:  "MetadataRequest",
			about: "Ask for partition count of topic \"events\".",
			bytes: proto.MetadataRequest{Topic: "events"}.Encode(),
			fields: map[string]any{
				"Topic": "events",
			},
		},
		{
			name:  "MetadataResponse",
			about: "Broker reports partition count = 8.",
			bytes: proto.MetadataResponse{PartitionCount: 8}.Encode(),
			fields: map[string]any{
				"PartitionCount": 8,
			},
		},
		{
			name:  "FetchResponse",
			about: "Two records on topic \"events\", codec=None. Each record is framed with a 4-byte length prefix and a trailing CRC32C.",
			bytes: proto.FetchResponse{
				Codec: proto.CodecNone,
				Records: []proto.Record{
					{Offset: 100, Timestamp: 1700000000000, Key: []byte("k1"), Value: []byte("v1")},
					{Offset: 101, Timestamp: 1700000001000, Key: []byte("k2"), Value: []byte("v2")},
				},
			}.Encode(),
			fields: map[string]any{
				"Codec": int(proto.CodecNone),
				"Records": []any{
					map[string]any{
						"Offset":     100,
						"Timestamp":  1700000000000,
						"Key_b64":    base64.StdEncoding.EncodeToString([]byte("k1")),
						"Value_b64":  base64.StdEncoding.EncodeToString([]byte("v1")),
						"HeaderKeys": []any{},
					},
					map[string]any{
						"Offset":     101,
						"Timestamp":  1700000001000,
						"Key_b64":    base64.StdEncoding.EncodeToString([]byte("k2")),
						"Value_b64":  base64.StdEncoding.EncodeToString([]byte("v2")),
						"HeaderKeys": []any{},
					},
				},
			},
		},
		{
			name:  "FetchResponse_LZ4",
			about: "Two records on topic \"events\", codec=LZ4. The payload (count u32 + framed records) is LZ4-block compressed; the wire layout is [codec=1][uncompressedLen u32][compressed bytes]. Values are intentionally repetitive so the compressor emits LZ4 rather than falling back to codec=None.",
			bytes: proto.FetchResponse{
				Codec: proto.CodecLZ4,
				Records: []proto.Record{
					{Offset: 200, Timestamp: 1700000002000, Key: []byte("k1"), Value: []byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")},
					{Offset: 201, Timestamp: 1700000003000, Key: []byte("k2"), Value: []byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")},
				},
			}.Encode(),
			fields: map[string]any{
				"Codec": int(proto.CodecLZ4),
				"Records": []any{
					map[string]any{
						"Offset":     200,
						"Timestamp":  1700000002000,
						"Key_b64":    base64.StdEncoding.EncodeToString([]byte("k1")),
						"Value_b64":  base64.StdEncoding.EncodeToString([]byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")),
						"HeaderKeys": []any{},
					},
					map[string]any{
						"Offset":     201,
						"Timestamp":  1700000003000,
						"Key_b64":    base64.StdEncoding.EncodeToString([]byte("k2")),
						"Value_b64":  base64.StdEncoding.EncodeToString([]byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")),
						"HeaderKeys": []any{},
					},
				},
			},
		},
		{
			name:  "ProduceBatchRequest",
			about: "Append three inline records to topic \"events\", partition 0, codec=None. Records are inline (no framing / no CRC) — the CRC framing only applies on the Fetch response side.",
			bytes: proto.ProduceBatchRequest{
				Topic:     "events",
				Partition: 0,
				Codec:     proto.CodecNone,
				Records: []proto.Record{
					{Key: []byte("a"), Value: []byte("1")},
					{Key: []byte("b"), Value: []byte("2")},
					{Key: []byte("c"), Value: []byte("3")},
				},
			}.Encode(),
			fields: map[string]any{
				"Topic":     "events",
				"Partition": 0,
				"Codec":     int(proto.CodecNone),
				"Records": []any{
					map[string]any{
						"Offset":     0,
						"Timestamp":  0,
						"Key_b64":    base64.StdEncoding.EncodeToString([]byte("a")),
						"Value_b64":  base64.StdEncoding.EncodeToString([]byte("1")),
						"HeaderKeys": []any{},
					},
					map[string]any{
						"Offset":     0,
						"Timestamp":  0,
						"Key_b64":    base64.StdEncoding.EncodeToString([]byte("b")),
						"Value_b64":  base64.StdEncoding.EncodeToString([]byte("2")),
						"HeaderKeys": []any{},
					},
					map[string]any{
						"Offset":     0,
						"Timestamp":  0,
						"Key_b64":    base64.StdEncoding.EncodeToString([]byte("c")),
						"Value_b64":  base64.StdEncoding.EncodeToString([]byte("3")),
						"HeaderKeys": []any{},
					},
				},
			},
		},
		{
			name:  "ProduceBatchResponse",
			about: "Broker acknowledges a 3-record batch starting at offset 100.",
			bytes: proto.ProduceBatchResponse{BaseOffset: 100, Count: 3}.Encode(),
			fields: map[string]any{
				"BaseOffset": 100,
				"Count":      3,
			},
		},
		{
			name:  "CommitRequest",
			about: "Consumer group \"analytics\" commits offset 500 for topic \"events\", partition 2. Response is a bare Status byte via the frame layer.",
			bytes: proto.CommitRequest{
				Group:     "analytics",
				Topic:     "events",
				Partition: 2,
				Offset:    500,
			}.Encode(),
			fields: map[string]any{
				"Group":     "analytics",
				"Topic":     "events",
				"Partition": 2,
				"Offset":    500,
			},
		},
		{
			name:  "JoinGroupRequest",
			about: "Member with empty ID joins group \"analytics\" with interest in topic \"events\". The broker assigns a MemberID on first join and returns partition assignments in JoinGroupResponse.",
			bytes: proto.JoinGroupRequest{
				Group:    "analytics",
				MemberID: "",
				Topics:   []string{"events"},
			}.Encode(),
			fields: map[string]any{
				"Group":    "analytics",
				"MemberID": "",
				"Topics":   []any{"events"},
			},
		},
		{
			name:  "JoinGroupResponse",
			about: "Broker assigns member-id \"m1\" at generation 3 with two partition assignments. CommittedOffset=-1 (NoOffset) means the partition has never been committed under this group.",
			bytes: proto.JoinGroupResponse{
				MemberID:   "m1",
				Generation: 3,
				Assignments: []proto.AssignmentEntry{
					{Topic: "events", Partition: 0, CommittedOffset: 100},
					{Topic: "events", Partition: 1, CommittedOffset: -1},
				},
			}.Encode(),
			fields: map[string]any{
				"MemberID":   "m1",
				"Generation": 3,
				"Assignments": []any{
					map[string]any{"Topic": "events", "Partition": 0, "CommittedOffset": 100},
					map[string]any{"Topic": "events", "Partition": 1, "CommittedOffset": -1},
				},
			},
		},
		{
			name:  "HeartbeatRequest",
			about: "Long-poll heartbeat for member \"m1\" at generation 3 in group \"analytics\", waiting up to 30s for a rebalance signal. MaxWaitMs=0 preserves the historical fire-and-forget semantic.",
			bytes: proto.HeartbeatRequest{
				Group:      "analytics",
				MemberID:   "m1",
				Generation: 3,
				MaxWaitMs:  30000,
			}.Encode(),
			fields: map[string]any{
				"Group":      "analytics",
				"MemberID":   "m1",
				"Generation": 3,
				"MaxWaitMs":  30000,
			},
		},
		{
			name:  "HeartbeatResponse",
			about: "Broker signals a rebalance is pending — the member must rejoin on the next cycle.",
			bytes: proto.HeartbeatResponse{RebalanceNeeded: true}.Encode(),
			fields: map[string]any{
				"RebalanceNeeded": true,
			},
		},
		{
			name:  "LeaveGroupRequest",
			about: "Member \"m1\" deregisters cleanly from group \"analytics\". Response is a bare Status byte via the frame layer.",
			bytes: proto.LeaveGroupRequest{Group: "analytics", MemberID: "m1"}.Encode(),
			fields: map[string]any{
				"Group":    "analytics",
				"MemberID": "m1",
			},
		},
		{
			name:   "ListTopicsRequest",
			about:  "Admin lists every topic the broker knows about. The request body is empty.",
			bytes:  proto.ListTopicsRequest{}.Encode(),
			fields: map[string]any{},
		},
		{
			name:  "UpdateTopicConfigRequest",
			about: "Admin tunes topic \"events\" retention to 14d and segment size to 256 MiB without recreating it. PartitionCount is NOT modifiable. Response is a bare Status byte via the frame layer.",
			bytes: proto.UpdateTopicConfigRequest{
				Name:         "events",
				RetentionMs:  14 * 24 * 60 * 60 * 1000,
				SegmentBytes: 256 * 1024 * 1024,
			}.Encode(),
			fields: map[string]any{
				"Name":         "events",
				"RetentionMs":  14 * 24 * 60 * 60 * 1000,
				"SegmentBytes": 256 * 1024 * 1024,
			},
		},
		{
			name:  "DeleteTopicRequest",
			about: "Admin removes topic \"events\" and every record on it. Response is a bare Status byte via the frame layer.",
			bytes: proto.DeleteTopicRequest{Name: "events"}.Encode(),
			fields: map[string]any{
				"Name": "events",
			},
		},
		{
			name:   "ListGroupsRequest",
			about:  "Admin lists every consumer group the manager knows about. Request body is empty.",
			bytes:  proto.ListGroupsRequest{}.Encode(),
			fields: map[string]any{},
		},
		{
			name:  "ListGroupOffsetsRequest",
			about: "Admin asks the manager for group \"analytics\"'s committed cursor on every (topic, partition) it has touched.",
			bytes: proto.ListGroupOffsetsRequest{Group: "analytics"}.Encode(),
			fields: map[string]any{
				"Group": "analytics",
			},
		},
		{
			name:  "ListGroupOffsetsResponse",
			about: "Group \"analytics\" cursors on 3 (topic, partition) pairs. events/0 is caught up (committed=HighWater=1000). events/1 has lag=50. audit/0 is assigned but never committed (Committed=NoOffset=-1).",
			bytes: proto.ListGroupOffsetsResponse{
				Entries: []proto.GroupOffsetEntry{
					{Topic: "events", Partition: 0, Committed: 1000, HighWater: 1000},
					{Topic: "events", Partition: 1, Committed: 950, HighWater: 1000},
					{Topic: "audit", Partition: 0, Committed: -1, HighWater: 42},
				},
			}.Encode(),
			fields: map[string]any{
				"Entries": []any{
					map[string]any{"Topic": "events", "Partition": 0, "Committed": 1000, "HighWater": 1000},
					map[string]any{"Topic": "events", "Partition": 1, "Committed": 950, "HighWater": 1000},
					map[string]any{"Topic": "audit", "Partition": 0, "Committed": -1, "HighWater": 42},
				},
			},
		},
		{
			name:  "DeleteGroupRequest",
			about: "Admin drops consumer group \"backfill\" from the broker's registry. Response is a bare Status byte via the frame layer.",
			bytes: proto.DeleteGroupRequest{Group: "backfill"}.Encode(),
			fields: map[string]any{
				"Group": "backfill",
			},
		},
		{
			name:  "FetchSegmentChunkRequest",
			about: "Backup tool reads 1 MiB from the .log file of the segment at base=1000 on topic \"events\", partition 0, starting 65536 bytes in. kind=0 is SegmentLog; kind=1 would be SegmentIdx.",
			bytes: proto.FetchSegmentChunkRequest{
				Topic:     "events",
				Partition: 0,
				Base:      1000,
				Kind:      proto.SegmentLog,
				Offset:    65536,
				MaxBytes:  1024 * 1024,
			}.Encode(),
			fields: map[string]any{
				"Topic":     "events",
				"Partition": 0,
				"Base":      1000,
				"Kind":      int(proto.SegmentLog),
				"Offset":    65536,
				"MaxBytes":  1024 * 1024,
			},
		},
		{
			name:  "FetchSegmentChunkResponse",
			about: "Broker returns 8 bytes (the magic \"HOLOCRON\" header of the referenced .log file). Fewer bytes than MaxBytes signal end-of-file at the segment's listed size.",
			bytes: proto.FetchSegmentChunkResponse{
				Bytes: []byte("HOLOCRON"),
			}.Encode(),
			fields: map[string]any{
				"Bytes_b64": base64.StdEncoding.EncodeToString([]byte("HOLOCRON")),
			},
		},
		{
			name:  "ListSegmentsRequest",
			about: "Operator asks broker for the segment manifest of topic \"events\", partition 0. Used by mirroring / backup tools to enumerate segment files before pulling bytes via FetchSegmentChunk.",
			bytes: proto.ListSegmentsRequest{Topic: "events", Partition: 0}.Encode(),
			fields: map[string]any{
				"Topic":     "events",
				"Partition": 0,
			},
		},
		{
			name:  "ListSegmentsResponse",
			about: "Three segments in ascending base-offset order; the highest-base is the broker's currently active segment (base=2000, 32 KiB written so far). Earlier two are sealed at 1 MiB apiece. Each entry is (base (i64), logSize (i64), idxSize (i64)).",
			bytes: proto.ListSegmentsResponse{
				Segments: []proto.SegmentInfo{
					{Base: 0, LogSize: 1024 * 1024, IdxSize: 4096},
					{Base: 1000, LogSize: 1024 * 1024, IdxSize: 4096},
					{Base: 2000, LogSize: 32 * 1024, IdxSize: 512},
				},
			}.Encode(),
			fields: map[string]any{
				"Segments": []any{
					map[string]any{"Base": 0, "LogSize": 1024 * 1024, "IdxSize": 4096},
					map[string]any{"Base": 1000, "LogSize": 1024 * 1024, "IdxSize": 4096},
					map[string]any{"Base": 2000, "LogSize": 32 * 1024, "IdxSize": 512},
				},
			},
		},
		{
			name:  "AddVoterRequest",
			about: "Operator asks the leader to admit node-4 at 10.0.0.4:9094 as a voter. Leader-only — followers respond StatusNotLeader. Response body is a bare Status byte via the frame layer.",
			bytes: proto.AddVoterRequest{ID: "node-4", Addr: "10.0.0.4:9094"}.Encode(),
			fields: map[string]any{
				"ID":   "node-4",
				"Addr": "10.0.0.4:9094",
			},
		},
		{
			name:  "RemoveVoterRequest",
			about: "Operator asks the leader to evict node-3 from the Raft config. Leader-only — followers respond StatusNotLeader. Response body is a bare Status byte via the frame layer.",
			bytes: proto.RemoveVoterRequest{ID: "node-3"}.Encode(),
			fields: map[string]any{
				"ID": "node-3",
			},
		},
		{
			name:   "ClusterMembersRequest",
			about:  "Operator asks a broker for the current Raft voter roster. Request body is empty; any node can serve it (routed locally).",
			bytes:  proto.ClusterMembersRequest{}.Encode(),
			fields: map[string]any{},
		},
		{
			name:  "ClusterMembersResponse",
			about: "Three-voter cluster: node-1 through node-3, each at 10.0.0.x:9094. Per-voter tuples are (id (u32-string), addr (u32-string)).",
			bytes: proto.ClusterMembersResponse{
				Members: []proto.ClusterMember{
					{ID: "node-1", Addr: "10.0.0.1:9094"},
					{ID: "node-2", Addr: "10.0.0.2:9094"},
					{ID: "node-3", Addr: "10.0.0.3:9094"},
				},
			}.Encode(),
			fields: map[string]any{
				"Members": []any{
					map[string]any{"ID": "node-1", "Addr": "10.0.0.1:9094"},
					map[string]any{"ID": "node-2", "Addr": "10.0.0.2:9094"},
					map[string]any{"ID": "node-3", "Addr": "10.0.0.3:9094"},
				},
			},
		},
		{
			name:   "ClusterStatusRequest",
			about:  "Operator asks a broker to report its Raft leader view. Request body is empty.",
			bytes:  proto.ClusterStatusRequest{}.Encode(),
			fields: map[string]any{},
		},
		{
			name:  "ClusterStatusResponse",
			about: "Responding broker (node-2) reports it is a follower and names the current leader as node-1 at 10.0.0.1:9094.",
			bytes: proto.ClusterStatusResponse{
				NodeID:     "node-2",
				IsLeader:   false,
				LeaderID:   "node-1",
				LeaderAddr: "10.0.0.1:9094",
			}.Encode(),
			fields: map[string]any{
				"NodeID":     "node-2",
				"IsLeader":   false,
				"LeaderID":   "node-1",
				"LeaderAddr": "10.0.0.1:9094",
			},
		},
		{
			name:  "DescribeGroupRequest",
			about: "Admin asks the manager for the full member/assignment detail of consumer group \"analytics\".",
			bytes: proto.DescribeGroupRequest{Group: "analytics"}.Encode(),
			fields: map[string]any{
				"Group": "analytics",
			},
		},
		{
			name:  "DescribeGroupResponse",
			about: "Full per-member detail for consumer group \"analytics\" at generation 7. Two members own 3 partitions between them on topics \"events\" + \"audit\".",
			bytes: proto.DescribeGroupResponse{
				Name:       "analytics",
				Generation: 7,
				Topics:     []string{"events", "audit"},
				Members: []proto.MemberAssignment{
					{
						MemberID: "m-1",
						Partitions: []proto.PartitionRef{
							{Topic: "events", Index: 0},
							{Topic: "events", Index: 1},
						},
					},
					{
						MemberID: "m-2",
						Partitions: []proto.PartitionRef{
							{Topic: "audit", Index: 0},
						},
					},
				},
			}.Encode(),
			fields: map[string]any{
				"Name":       "analytics",
				"Generation": 7,
				"Topics":     []any{"events", "audit"},
				"Members": []any{
					map[string]any{
						"MemberID": "m-1",
						"Partitions": []any{
							map[string]any{"Topic": "events", "Index": 0},
							map[string]any{"Topic": "events", "Index": 1},
						},
					},
					map[string]any{
						"MemberID": "m-2",
						"Partitions": []any{
							map[string]any{"Topic": "audit", "Index": 0},
						},
					},
				},
			},
		},
		{
			name:  "ListGroupsResponse",
			about: "Two groups: \"analytics\" (gen 7, 3 members, subscribed to \"events\" + \"audit\") and \"backfill\" (gen 1, 1 member, subscribed to \"events\" only).",
			bytes: proto.ListGroupsResponse{
				Groups: []proto.GroupSummary{
					{Name: "analytics", Generation: 7, MemberCount: 3, Topics: []string{"events", "audit"}},
					{Name: "backfill", Generation: 1, MemberCount: 1, Topics: []string{"events"}},
				},
			}.Encode(),
			fields: map[string]any{
				"Groups": []any{
					map[string]any{
						"Name":        "analytics",
						"Generation":  7,
						"MemberCount": 3,
						"Topics":      []any{"events", "audit"},
					},
					map[string]any{
						"Name":        "backfill",
						"Generation":  1,
						"MemberCount": 1,
						"Topics":      []any{"events"},
					},
				},
			},
		},
		{
			name:  "ListTopicsResponse",
			about: "Two topics: \"events\" (4 partitions, 7d retention, 128 MiB segments, owned by tenant \"team-a\") and \"audit\" (1 partition, 30d retention, 64 MiB segments, unowned/operator-visible).",
			bytes: proto.ListTopicsResponse{
				Topics: []proto.TopicConfig{
					{
						Name:           "events",
						PartitionCount: 4,
						RetentionMs:    7 * 24 * 60 * 60 * 1000,
						SegmentBytes:   128 * 1024 * 1024,
						Account:        "team-a",
					},
					{
						Name:           "audit",
						PartitionCount: 1,
						RetentionMs:    30 * 24 * 60 * 60 * 1000,
						SegmentBytes:   64 * 1024 * 1024,
						Account:        "",
					},
				},
			}.Encode(),
			fields: map[string]any{
				"Topics": []any{
					map[string]any{
						"Name":           "events",
						"PartitionCount": 4,
						"RetentionMs":    7 * 24 * 60 * 60 * 1000,
						"SegmentBytes":   128 * 1024 * 1024,
						"Account":        "team-a",
					},
					map[string]any{
						"Name":           "audit",
						"PartitionCount": 1,
						"RetentionMs":    30 * 24 * 60 * 60 * 1000,
						"SegmentBytes":   64 * 1024 * 1024,
						"Account":        "",
					},
				},
			},
		},
		{
			name:  "QueuePublishRequest",
			about: "Append one record to queue \"orders\" for immediate delivery. DelayMs is zero, so no delay trailer is emitted and these bytes are identical to a pre-delay client's frame.",
			bytes: proto.QueuePublishRequest{
				Queue:  "orders",
				Record: proto.Record{Key: []byte("order-1"), Value: []byte("{\"id\":1}")},
			}.Encode(),
			fields: map[string]any{
				"Queue":     "orders",
				"Key_b64":   base64.StdEncoding.EncodeToString([]byte("order-1")),
				"Value_b64": base64.StdEncoding.EncodeToString([]byte("{\"id\":1}")),
				"DelayMs":   0,
			},
		},
		{
			name:  "QueuePublishRequest+DelayMs",
			about: "Same publish deferred by 15 minutes (SQS DelaySeconds parity). DelayMs is an 8-byte big-endian trailer after the record; a broker predating the field ignores it. NOTE: because the zero value is elided, this trailer is NOT positional — a future field on this request must be length-prefixed or tagged, not appended as another bare trailer.",
			bytes: proto.QueuePublishRequest{
				Queue:   "orders",
				Record:  proto.Record{Key: []byte("order-1"), Value: []byte("{\"id\":1}")},
				DelayMs: 900_000,
			}.Encode(),
			fields: map[string]any{
				"Queue":     "orders",
				"Key_b64":   base64.StdEncoding.EncodeToString([]byte("order-1")),
				"Value_b64": base64.StdEncoding.EncodeToString([]byte("{\"id\":1}")),
				"DelayMs":   900000,
			},
		},
		{
			name:  "QueuePublishRequest+MessageGroup",
			about: "Same publish tagged with message group \"cust-7\" for per-group delivery affinity (SQS FIFO MessageGroupId parity). The group rides as the reserved holocron.queue.group record header, NOT as a request trailer — the DelayMs note above is why: a second bare trailer on this request would be ambiguous once the first one elides. Any SDK can request affinity by appending this header.",
			bytes: proto.QueuePublishRequest{
				Queue: "orders",
				Record: proto.Record{
					Key:     []byte("order-1"),
					Value:   []byte("{\"id\":1}"),
					Headers: []proto.Header{{Key: proto.HeaderQueueGroup, Value: []byte("cust-7")}},
				},
			}.Encode(),
			fields: map[string]any{
				"Queue":                        "orders",
				"Key_b64":                      base64.StdEncoding.EncodeToString([]byte("order-1")),
				"Value_b64":                    base64.StdEncoding.EncodeToString([]byte("{\"id\":1}")),
				"Header[holocron.queue.group]": "cust-7",
				"DelayMs":                      0,
			},
		},
		{
			name:  "QueueConsumeResponse",
			about: "One delivery of an ungrouped record: HasMessage=1, then DeliveryID (u64), DeliveryCount (u32), DeadlineAtUnixNanos (u64), then the record. MessageGroup is empty and therefore elided, so these bytes are identical to a pre-affinity broker's frame.",
			bytes: proto.QueueConsumeResponse{
				HasMessage:          true,
				DeliveryID:          42,
				DeliveryCount:       1,
				DeadlineAtUnixNanos: 1700000000000000000,
				Record:              proto.Record{Key: []byte("order-1"), Value: []byte("{\"id\":1}")},
			}.Encode(),
			fields: map[string]any{
				"HasMessage":          true,
				"DeliveryID":          42,
				"DeliveryCount":       1,
				"DeadlineAtUnixNanos": int64(1700000000000000000),
				"Key_b64":             base64.StdEncoding.EncodeToString([]byte("order-1")),
				"Value_b64":           base64.StdEncoding.EncodeToString([]byte("{\"id\":1}")),
				"MessageGroup":        "",
			},
		},
		{
			name:  "QueueConsumeResponse+MessageGroup",
			about: "Same delivery, reporting the message group it belongs to. MessageGroup is a length-prefixed string trailer after the record, elided when empty — so, like DelayMs, it is NOT positional: a future field here must be tagged rather than appended as another bare trailer. The group is reported explicitly rather than read back off the record headers, which the queue WAL does not persist.",
			bytes: proto.QueueConsumeResponse{
				HasMessage:          true,
				DeliveryID:          42,
				DeliveryCount:       1,
				DeadlineAtUnixNanos: 1700000000000000000,
				Record:              proto.Record{Key: []byte("order-1"), Value: []byte("{\"id\":1}")},
				MessageGroup:        "cust-7",
			}.Encode(),
			fields: map[string]any{
				"HasMessage":          true,
				"DeliveryID":          42,
				"DeliveryCount":       1,
				"DeadlineAtUnixNanos": int64(1700000000000000000),
				"Key_b64":             base64.StdEncoding.EncodeToString([]byte("order-1")),
				"Value_b64":           base64.StdEncoding.EncodeToString([]byte("{\"id\":1}")),
				"MessageGroup":        "cust-7",
			},
		},
	}
}

func writeMarkdown(w io.Writer, examples []example) {
	fmt.Fprintln(w, "# Wire v1 — byte-level examples")
	fmt.Fprintln(w)
	fmt.Fprintf(w, "Generated from `scripts/wire-capture/main.go` against `proto.StableAPIVersion = %d`,\n", proto.StableAPIVersion)
	fmt.Fprintf(w, "`proto.WireVersion = %d`. Regenerate with:\n", proto.WireVersion)
	fmt.Fprintln(w)
	fmt.Fprintln(w, "```")
	fmt.Fprintln(w, "go run ./scripts/wire-capture --format=markdown > docs/wire-v1-examples.md")
	fmt.Fprintln(w, "```")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Each block shows the Encode output of a canonical instance of the")
	fmt.Fprintln(w, "named type. SDK authors can cross-check their own encoders against")
	fmt.Fprintln(w, "these bytes; if the hex diverges, one side is wrong.")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "A machine-readable version of the same data (JSON struct pairs + hex)")
	fmt.Fprintln(w, "lives in [`wire-v1-fixtures.json`](wire-v1-fixtures.json) — load that")
	fmt.Fprintln(w, "in an SDK test suite rather than parsing these dumps.")
	fmt.Fprintln(w)

	for _, ex := range examples {
		fmt.Fprintf(w, "## %s\n", ex.name)
		fmt.Fprintln(w)
		fmt.Fprintln(w, ex.about)
		fmt.Fprintln(w)
		fmt.Fprintln(w, "```")
		fmt.Fprint(w, strings.TrimRight(hex.Dump(ex.bytes), "\n"))
		fmt.Fprintln(w)
		fmt.Fprintln(w, "```")
		fmt.Fprintln(w)
	}
}

func writeJSON(w io.Writer, examples []example) {
	type entry struct {
		Name   string         `json:"name"`
		About  string         `json:"about"`
		Struct map[string]any `json:"struct"`
		Hex    string         `json:"hex"`
	}
	type doc struct {
		StableAPIVersion int     `json:"stable_api_version"`
		WireVersion      int     `json:"wire_version"`
		Entries          []entry `json:"entries"`
	}
	out := doc{
		StableAPIVersion: int(proto.StableAPIVersion),
		WireVersion:      int(proto.WireVersion),
		Entries:          make([]entry, 0, len(examples)),
	}
	for _, ex := range examples {
		out.Entries = append(out.Entries, entry{
			Name:   ex.name,
			About:  ex.about,
			Struct: ex.fields,
			Hex:    hex.EncodeToString(ex.bytes),
		})
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
