package inspect

import (
	"encoding/base64"

	"github.com/jedi-knights/holocron/broker/internal/server"
	"github.com/jedi-knights/holocron/proto"
)

// Health is the capability-probe response. The UI fetches this first
// and degrades per-feature from Capabilities.
type Health struct {
	Status      string `json:"status"`
	NodeID      string `json:"node_id,omitempty"`
	IsLeader    bool   `json:"is_leader"`
	WireVersion uint8  `json:"wire_version"`
	// Capabilities names what this broker can serve, as a string
	// array the client tests membership against. Deliberately not a
	// version number: a client asks "can you do X", never "is your
	// version >= N", so a broker can gain and lose capabilities
	// (an embedded broker has no clients endpoint) without the
	// client doing version arithmetic.
	Capabilities []string `json:"capabilities"`
}

// Capability names. Exported so a client package (or a test) refers to
// the same string the server emits.
const (
	CapabilityTopics  = "topics"
	CapabilityRecords = "records"
	CapabilityLag     = "lag"
	CapabilityGroups  = "groups"
	CapabilityClients = "clients"
	CapabilityEvents  = "events"
)

// Overview is the single-request dashboard summary.
type Overview struct {
	TopicCount     int    `json:"topic_count"`
	PartitionCount int    `json:"partition_count"`
	IsLeader       bool   `json:"is_leader"`
	NodeID         string `json:"node_id,omitempty"`
	// OpenConnections counts wire connections only. MQTT and MQTT-WS
	// connections terminate in a different listener and are not in
	// the registry, so they are not counted here.
	OpenConnections   int   `json:"open_connections"`
	EventsSubscribers int   `json:"events_subscribers"`
	EventsDropped     int64 `json:"events_dropped"`
	WireListener      bool  `json:"wire_listener"`
}

// TopicSummary is one entry in the /topics listing.
type TopicSummary struct {
	Name         string `json:"name"`
	Partitions   int32  `json:"partitions"`
	RetentionMs  int64  `json:"retention_ms"`
	SegmentBytes int64  `json:"segment_bytes"`
	Account      string `json:"account,omitempty"`
	Compacted    bool   `json:"compacted"`
}

// TopicDetail adds per-partition watermarks to TopicSummary.
//
// There is deliberately no earliest-offset or retained-range field:
// the broker tracks no low watermark, so any such number would be a
// lie the moment retention runs. Clients infer the retained floor from
// the offset of the first record a from=0 read actually returns.
type TopicDetail struct {
	TopicSummary
	// PartitionWatermarks must NOT be named "partitions": the embedded
	// TopicSummary already uses that JSON key for the partition *count*,
	// and encoding/json resolves a same-key collision by depth — the
	// outer field silently wins and the count vanishes from the
	// response. That would also make `partitions` a number on /topics
	// and an array on /topics/{topic}, which is a nasty footgun for any
	// client that reads the field by name.
	PartitionWatermarks []PartitionInfo `json:"partition_watermarks"`
}

// PartitionInfo is one partition's watermark.
type PartitionInfo struct {
	Partition int32 `json:"partition"`
	HighWater int64 `json:"high_water"`
}

// RecordsPage is the /records response envelope. From and Limit echo
// the effective values after defaulting and clamping, so a client can
// see that its requested limit was capped.
type RecordsPage struct {
	Topic     string       `json:"topic"`
	Partition int32        `json:"partition"`
	HighWater int64        `json:"high_water"`
	From      int64        `json:"from"`
	Limit     int          `json:"limit"`
	Records   []RecordView `json:"records"`
}

// RecordView is one record, with bytes base64-encoded.
//
// KeyB64 and ValueB64 are pointers so an absent key or value encodes
// as JSON null, distinct from a present-but-empty one encoding as "".
// The distinction is real in the log and visible in the UI, which
// renders "(no key)" and "(empty)" differently; collapsing them here
// would lose the information before the client ever sees it.
type RecordView struct {
	Offset    int64        `json:"offset"`
	Timestamp int64        `json:"timestamp"`
	KeyB64    *string      `json:"key_b64"`
	ValueB64  *string      `json:"value_b64"`
	Headers   []HeaderView `json:"headers,omitempty"`
}

// HeaderView is one record header. The key is UTF-8 by contract, so
// it ships as a plain string; the value is arbitrary bytes.
type HeaderView struct {
	Key      string `json:"key"`
	ValueB64 string `json:"value_b64"`
}

// GroupSummaryView is one entry in the /groups listing.
type GroupSummaryView struct {
	Name        string   `json:"name"`
	Generation  int32    `json:"generation"`
	MemberCount int32    `json:"member_count"`
	Topics      []string `json:"topics"`
}

// GroupDetailView adds members and committed offsets to the summary.
//
// There is deliberately no per-member last-heartbeat field: the groups
// manager exposes no accessor for it, and deriving one from generation
// changes would be a fabrication. Clients should surface the session
// timeout instead so a ghost member is explainable.
type GroupDetailView struct {
	Name       string            `json:"name"`
	Generation int32             `json:"generation"`
	Topics     []string          `json:"topics"`
	Members    []MemberView      `json:"members"`
	Offsets    []GroupOffsetView `json:"offsets"`
}

// MemberView is one member's current partition assignment.
type MemberView struct {
	MemberID   string             `json:"member_id"`
	Partitions []PartitionRefView `json:"partitions"`
}

// PartitionRefView addresses one partition.
type PartitionRefView struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
}

// GroupOffsetView joins a committed offset to the partition's current
// high water so the client does not have to compute lag itself (and
// cannot compute it from two reads taken at different moments).
type GroupOffsetView struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Committed int64  `json:"committed"`
	HighWater int64  `json:"high_water"`
	Lag       int64  `json:"lag"`
}

// LagView is one (group, topic, partition) lag reading.
type LagView struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Group     string `json:"group"`
	Lag       int64  `json:"lag"`
}

// ClientInfo is re-exported so clients of this package do not import
// the wire server package for the /clients payload shape.
type ClientInfo = server.ClientInfo

// errorBody is the single error shape every failing route returns.
// The message is always generic — storage paths, wrapped sentinel
// chains, and driver text stay in the server's logs.
type errorBody struct {
	Error  string `json:"error"`
	Status int    `json:"status"`
}

// topicSummary projects a registry entry into its wire-facing shape.
func topicSummary(cfg proto.TopicConfig) TopicSummary {
	return TopicSummary{
		Name:         cfg.Name,
		Partitions:   cfg.PartitionCount,
		RetentionMs:  cfg.RetentionMs,
		SegmentBytes: cfg.SegmentBytes,
		Account:      cfg.Account,
		Compacted:    cfg.Compacted,
	}
}

// recordView encodes one record for transport.
func recordView(r proto.Record) RecordView {
	out := RecordView{
		Offset:    r.Offset,
		Timestamp: r.Timestamp,
		KeyB64:    encodeOptional(r.Key),
		ValueB64:  encodeOptional(r.Value),
	}
	if len(r.Headers) > 0 {
		out.Headers = make([]HeaderView, 0, len(r.Headers))
		for _, h := range r.Headers {
			out.Headers = append(out.Headers, HeaderView{
				Key:      h.Key,
				ValueB64: base64.StdEncoding.EncodeToString(h.Value),
			})
		}
	}
	return out
}

// encodeOptional returns nil for an absent (nil) byte slice and a
// pointer to the base64 encoding otherwise, preserving the
// absent-vs-empty distinction through JSON.
func encodeOptional(b []byte) *string {
	if b == nil {
		return nil
	}
	s := base64.StdEncoding.EncodeToString(b)
	return &s
}
