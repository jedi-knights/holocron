// Command wire-capture emits one hex-dump block per wire type into
// docs/wire-v1-examples.md so SDK authors can cross-check their
// encoders against the canonical byte layout. Regenerate with:
//
//	go run ./scripts/wire-capture > docs/wire-v1-examples.md
//
// Hex dumps are produced from the Encode functions in the proto
// package — if the encoding ever changes, the generated file's diff
// shows exactly which bytes moved.
package main

import (
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/jedi-knights/holocron/proto"
)

type example struct {
	name  string
	about string
	bytes []byte
}

func main() {
	examples := []example{
		{
			name:  "HandshakeRequest (API key)",
			about: "Client identifies itself with an API-key credential at connection open.",
			bytes: proto.HandshakeRequest{
				Version:        proto.WireVersion,
				CredentialKind: proto.CredentialAPIKey,
				Credential:     []byte("example-api-key"),
			}.Encode(),
		},
		{
			name:  "ProduceRequest",
			about: "Single record append to topic \"events\", partition 0.",
			bytes: proto.ProduceRequest{
				Topic:     "events",
				Partition: 0,
				Record: proto.Record{
					Key:   []byte("k"),
					Value: []byte("hello"),
				},
			}.Encode(),
		},
		{
			name:  "ProduceResponse",
			about: "Broker acknowledges offset 42.",
			bytes: proto.ProduceResponse{Offset: 42}.Encode(),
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
		},
		{
			name:  "HighWaterRequest",
			about: "Ask for the next-to-append offset of topic \"events\", partition 2.",
			bytes: proto.HighWaterRequest{Topic: "events", Partition: 2}.Encode(),
		},
		{
			name:  "HighWaterResponse",
			about: "Broker reports high-water = 1000.",
			bytes: proto.HighWaterResponse{HighWater: 1000}.Encode(),
		},
		{
			name:  "MetadataRequest",
			about: "Ask for partition count of topic \"events\".",
			bytes: proto.MetadataRequest{Topic: "events"}.Encode(),
		},
		{
			name:  "MetadataResponse",
			about: "Broker reports partition count = 8.",
			bytes: proto.MetadataResponse{PartitionCount: 8}.Encode(),
		},
	}

	write(os.Stdout, examples)
}

func write(w io.Writer, examples []example) {
	fmt.Fprintln(w, "# Wire v1 — byte-level examples")
	fmt.Fprintln(w)
	fmt.Fprintf(w, "Generated from `scripts/wire-capture/main.go` against `proto.StableAPIVersion = %d`,\n", proto.StableAPIVersion)
	fmt.Fprintf(w, "`proto.WireVersion = %d`. Regenerate with:\n", proto.WireVersion)
	fmt.Fprintln(w)
	fmt.Fprintln(w, "```")
	fmt.Fprintln(w, "go run ./scripts/wire-capture > docs/wire-v1-examples.md")
	fmt.Fprintln(w, "```")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Each block shows the Encode output of a canonical instance of the")
	fmt.Fprintln(w, "named type. SDK authors can cross-check their own encoders against")
	fmt.Fprintln(w, "these bytes; if the hex diverges, one side is wrong.")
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
