package proto

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// The wire-v1 conformance fixtures live at docs/wire-v1-fixtures.json
// and are consumed by non-Go SDK test suites (holocron-python,
// holocron-typescript, ...) as the canonical ground truth. This test
// proves the hex in each fixture is a round-trip fixpoint under the
// Go encoders:
//
//   1. Decode the hex into the type named in the fixture.
//   2. Re-encode the decoded value.
//   3. The re-encoded bytes MUST equal the original hex.
//
// If this test fails, either the fixture file is stale (regenerate
// with `go run ./scripts/wire-capture --format=json > docs/wire-v1-fixtures.json`)
// or an encoder/decoder in this package has drifted from the spec.
// Either way, don't merge until the test is green again.
//
// CI additionally runs the full regenerate-and-diff drift check on
// docs/wire-v1-examples.md and docs/wire-v1-fixtures.json.

type conformanceFixture struct {
	Name  string `json:"name"`
	About string `json:"about"`
	Hex   string `json:"hex"`
}

type conformanceDoc struct {
	StableAPIVersion int                  `json:"stable_api_version"`
	WireVersion      int                  `json:"wire_version"`
	Entries          []conformanceFixture `json:"entries"`
}

func TestWireV1_ConformanceFixtures_RoundTripThroughGoEncoders(t *testing.T) {
	// Arrange: fixtures are at <repo>/docs/wire-v1-fixtures.json. This
	// test runs with CWD = proto/, so step up one.
	path := filepath.Join("..", "docs", "wire-v1-fixtures.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read fixtures: %v (regenerate with `go run ./scripts/wire-capture --format=json > docs/wire-v1-fixtures.json`)", err)
	}
	var doc conformanceDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse fixtures: %v", err)
	}
	if doc.StableAPIVersion != int(StableAPIVersion) {
		t.Errorf("fixtures stable_api_version = %d, want %d", doc.StableAPIVersion, StableAPIVersion)
	}
	if doc.WireVersion != int(WireVersion) {
		t.Errorf("fixtures wire_version = %d, want %d", doc.WireVersion, WireVersion)
	}

	for _, e := range doc.Entries {
		t.Run(e.Name, func(t *testing.T) {
			raw, err := hex.DecodeString(e.Hex)
			if err != nil {
				t.Fatalf("bad hex: %v", err)
			}
			reEncoded, err := roundTripForType(e.Name, raw)
			if err != nil {
				t.Fatalf("round-trip: %v", err)
			}
			if hex.EncodeToString(reEncoded) != e.Hex {
				t.Errorf("hex mismatch after decode+re-encode\n  orig: %s\n  back: %s", e.Hex, hex.EncodeToString(reEncoded))
			}
		})
	}
}

// roundTripForType decodes raw into the named type and returns the
// re-encoded bytes. One case per name in the fixture file; adding a
// new fixture name without a case here fails the test loudly, which
// is the desired signal.
func roundTripForType(name string, raw []byte) ([]byte, error) {
	switch name {
	case "HandshakeRequest", "HandshakeRequest+ClientID":
		v, err := DecodeHandshakeRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "QueuePublishRequest", "QueuePublishRequest+DelayMs":
		// Both fixture variants share a decoder. The pair is what
		// proves the elided DelayMs trailer round-trips: the
		// zero-delay frame must re-encode without a trailer, and
		// the delayed frame must re-encode with one.
		v, err := DecodeQueuePublishRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "QueueBindRequest", "QueueBindRequest+Topic":
		// Both kinds share a decoder; the pair proves the required
		// trailing kind byte round-trips for direct and topic alike.
		v, err := DecodeQueueBindRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "QueueUnbindRequest":
		v, err := DecodeQueueUnbindRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "QueueBindingsResponse":
		v, err := DecodeQueueBindingsResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ProduceRequest":
		v, err := DecodeProduceRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ProduceResponse":
		v, err := DecodeProduceResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "FetchRequest":
		v, err := DecodeFetchRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "CreateTopicRequest":
		v, err := DecodeCreateTopicRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "HighWaterRequest":
		v, err := DecodeHighWaterRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "HighWaterResponse":
		v, err := DecodeHighWaterResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "MetadataRequest":
		v, err := DecodeMetadataRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "MetadataResponse":
		v, err := DecodeMetadataResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "FetchResponse", "FetchResponse_LZ4":
		v, err := DecodeFetchResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ProduceBatchRequest":
		v, err := DecodeProduceBatchRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ProduceBatchResponse":
		v, err := DecodeProduceBatchResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "CommitRequest":
		v, err := DecodeCommitRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "JoinGroupRequest":
		v, err := DecodeJoinGroupRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "JoinGroupResponse":
		v, err := DecodeJoinGroupResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "HeartbeatRequest":
		v, err := DecodeHeartbeatRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "HeartbeatResponse":
		v, err := DecodeHeartbeatResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ListGroupOffsetsRequest":
		v, err := DecodeListGroupOffsetsRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ListGroupOffsetsResponse":
		v, err := DecodeListGroupOffsetsResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "DeleteGroupRequest":
		v, err := DecodeDeleteGroupRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "FetchSegmentChunkRequest":
		v, err := DecodeFetchSegmentChunkRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "FetchSegmentChunkResponse":
		v, err := DecodeFetchSegmentChunkResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ListSegmentsRequest":
		v, err := DecodeListSegmentsRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ListSegmentsResponse":
		v, err := DecodeListSegmentsResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "AddVoterRequest":
		v, err := DecodeAddVoterRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "RemoveVoterRequest":
		v, err := DecodeRemoveVoterRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ClusterMembersRequest":
		v, err := DecodeClusterMembersRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ClusterMembersResponse":
		v, err := DecodeClusterMembersResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ClusterStatusRequest":
		v, err := DecodeClusterStatusRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ClusterStatusResponse":
		v, err := DecodeClusterStatusResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "DescribeGroupRequest":
		v, err := DecodeDescribeGroupRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "DescribeGroupResponse":
		v, err := DecodeDescribeGroupResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ListGroupsRequest":
		v, err := DecodeListGroupsRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ListGroupsResponse":
		v, err := DecodeListGroupsResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "UpdateTopicConfigRequest":
		v, err := DecodeUpdateTopicConfigRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "DeleteTopicRequest":
		v, err := DecodeDeleteTopicRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ListTopicsRequest":
		v, err := DecodeListTopicsRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "ListTopicsResponse":
		v, err := DecodeListTopicsResponse(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	case "LeaveGroupRequest":
		v, err := DecodeLeaveGroupRequest(raw)
		if err != nil {
			return nil, err
		}
		return v.Encode(), nil
	}
	return nil, &unknownFixtureError{name: name}
}

type unknownFixtureError struct{ name string }

func (e *unknownFixtureError) Error() string {
	return "conformance: unknown fixture type " + e.name + " (add a case to roundTripForType in proto/conformance_test.go)"
}
