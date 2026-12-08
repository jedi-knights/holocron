package inspect_test

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/broker/internal/groups"
	"github.com/jedi-knights/holocron/broker/internal/inspect"
	"github.com/jedi-knights/holocron/broker/internal/metrics"
	"github.com/jedi-knights/holocron/broker/internal/server"
	"github.com/jedi-knights/holocron/proto"
)

// seededSource returns a fake carrying a small but complete broker
// state: two topics in different accounts, records on one partition,
// one consumer group with committed offsets, and two client
// connections. Every handler test arranges from this so the account
// filtering assertions have something to filter.
func seededSource() *fakeSource {
	ordersP0 := proto.PartitionRef{Topic: "orders", Index: 0}
	return &fakeSource{
		nodeID:       "node-a",
		leader:       true,
		wireListener: true,
		topics: []proto.TopicConfig{
			{Name: "orders", PartitionCount: 2, RetentionMs: 60000, SegmentBytes: 1024, Compacted: true},
			{Name: "acme.billing", PartitionCount: 1, RetentionMs: 0, SegmentBytes: 2048, Account: "acme"},
		},
		highWater: map[proto.PartitionRef]int64{
			ordersP0:                          3,
			{Topic: "orders", Index: 1}:       0,
			{Topic: "acme.billing", Index: 0}: 7,
		},
		records: map[proto.PartitionRef][]proto.Record{
			ordersP0: {
				{Offset: 0, Timestamp: 1000, Key: []byte("k0"), Value: []byte("v0")},
				{Offset: 1, Timestamp: 2000, Key: nil, Value: []byte("v1"),
					Headers: []proto.Header{{Key: "trace", Value: []byte("abc")}}},
				{Offset: 2, Timestamp: 3000, Key: []byte{}, Value: nil},
			},
		},
		groupSummaries: []groups.GroupSummary{
			{Name: "billing-svc", Generation: 4, MemberCount: 1, Topics: []string{"orders"}},
		},
		groupDetails: map[string]groups.GroupDetails{
			"billing-svc": {
				Name: "billing-svc", Generation: 4, Topics: []string{"orders"},
				Members: []groups.MemberAssignment{
					{MemberID: "m-1", Partitions: []proto.PartitionRef{ordersP0}},
				},
			},
		},
		groupOffsets: map[string][]groups.OffsetEntry{
			"billing-svc": {{Topic: "orders", Partition: 0, Offset: 1}},
		},
		lag: []metrics.LagSample{
			{Topic: "orders", Partition: 0, Group: "billing-svc", Lag: 2},
		},
		clients: []server.ClientInfo{
			{ConnID: 1, ClientID: "ingest-7", RemoteAddr: "10.0.0.1:5000", Role: server.RoleProducer},
			{ConnID: 2, RemoteAddr: "10.0.0.2:5001", Account: "acme", Role: server.RoleConsumer},
		},
		subscribers: 3,
		dropped:     11,
	}
}

// get issues a GET through the handler and returns the recorder.
func get(t *testing.T, h http.Handler, target string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	return rec
}

// decode unmarshals a recorder body into v, failing the test on a
// non-200 status or malformed JSON.
func decode(t *testing.T, rec *httptest.ResponseRecorder, v any) {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), v); err != nil {
		t.Fatalf("decode %T: %v; body = %s", v, err, rec.Body.String())
	}
}

func TestHealth(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/health")

	// Assert
	var got struct {
		Status       string   `json:"status"`
		NodeID       string   `json:"node_id"`
		IsLeader     bool     `json:"is_leader"`
		WireVersion  uint8    `json:"wire_version"`
		Capabilities []string `json:"capabilities"`
	}
	decode(t, rec, &got)
	if got.Status != "ok" {
		t.Errorf("status = %q, want ok", got.Status)
	}
	if got.NodeID != "node-a" || !got.IsLeader {
		t.Errorf("node_id = %q, is_leader = %v; want node-a, true", got.NodeID, got.IsLeader)
	}
	if got.WireVersion != proto.StableAPIVersion {
		t.Errorf("wire_version = %d, want %d", got.WireVersion, proto.StableAPIVersion)
	}
	// Capabilities is the UI's feature-probe contract: a string array
	// it asks "can you do X" against, never version arithmetic.
	for _, want := range []string{"topics", "groups", "records", "clients", "lag"} {
		if !contains(got.Capabilities, want) {
			t.Errorf("capabilities %v missing %q", got.Capabilities, want)
		}
	}
}

func TestHealth_OmitsCapabilitiesTheBrokerCannotServe(t *testing.T) {
	// Arrange: no wire listener (embedded broker) and no group manager.
	src := seededSource()
	src.wireListener = false
	src.noGroupManager = true
	h := inspect.NewHandler(src)

	// Act
	rec := get(t, h, "/api/v1/health")

	// Assert
	var got struct {
		Capabilities []string `json:"capabilities"`
	}
	decode(t, rec, &got)
	for _, absent := range []string{"clients", "groups"} {
		if contains(got.Capabilities, absent) {
			t.Errorf("capabilities %v should not advertise %q", got.Capabilities, absent)
		}
	}
	if !contains(got.Capabilities, "topics") {
		t.Errorf("capabilities %v lost topics", got.Capabilities)
	}
}

func TestOverview(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/overview")

	// Assert
	var got struct {
		TopicCount        int    `json:"topic_count"`
		PartitionCount    int    `json:"partition_count"`
		IsLeader          bool   `json:"is_leader"`
		NodeID            string `json:"node_id"`
		OpenConnections   int    `json:"open_connections"`
		EventsSubscribers int    `json:"events_subscribers"`
		EventsDropped     int64  `json:"events_dropped"`
		WireListener      bool   `json:"wire_listener"`
	}
	decode(t, rec, &got)
	if got.TopicCount != 2 {
		t.Errorf("topic_count = %d, want 2", got.TopicCount)
	}
	if got.PartitionCount != 3 {
		t.Errorf("partition_count = %d, want 3", got.PartitionCount)
	}
	if got.OpenConnections != 2 {
		t.Errorf("open_connections = %d, want 2", got.OpenConnections)
	}
	if got.EventsSubscribers != 3 || got.EventsDropped != 11 {
		t.Errorf("events subscribers/dropped = %d/%d, want 3/11", got.EventsSubscribers, got.EventsDropped)
	}
	if !got.WireListener {
		t.Error("wire_listener = false, want true")
	}
}

func TestOverview_ReportsWireListenerFalseWhenEmbedded(t *testing.T) {
	// Arrange: an embedded broker that never called Listen.
	src := seededSource()
	src.wireListener = false
	src.clients = nil
	h := inspect.NewHandler(src)

	// Act
	rec := get(t, h, "/api/v1/overview")

	// Assert
	var got struct {
		OpenConnections int  `json:"open_connections"`
		WireListener    bool `json:"wire_listener"`
	}
	decode(t, rec, &got)
	if got.WireListener {
		t.Error("wire_listener = true, want false for an embedded broker")
	}
	if got.OpenConnections != 0 {
		t.Errorf("open_connections = %d, want 0", got.OpenConnections)
	}
}

func TestTopics_ListsEveryTopicForTheOperator(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/topics")

	// Assert
	var got []struct {
		Name       string `json:"name"`
		Partitions int32  `json:"partitions"`
		Compacted  bool   `json:"compacted"`
		Account    string `json:"account,omitempty"`
	}
	decode(t, rec, &got)
	if len(got) != 2 {
		t.Fatalf("got %d topics, want 2: %s", len(got), rec.Body.String())
	}
	// Compacted must survive the hop — the wire ListTopicsResponse
	// drops it, so the HTTP API reading the registry directly is the
	// only surface that reports it correctly.
	var orders bool
	for _, tpc := range got {
		if tpc.Name == "orders" {
			orders = true
			if !tpc.Compacted {
				t.Error("orders.compacted = false, want true")
			}
			if tpc.Partitions != 2 {
				t.Errorf("orders.partitions = %d, want 2", tpc.Partitions)
			}
		}
	}
	if !orders {
		t.Errorf("orders missing from %v", got)
	}
}

func TestTopics_FiltersByAccount(t *testing.T) {
	// Arrange: a tenant principal scoped to the acme account.
	h := inspect.NewHandler(seededSource(),
		inspect.WithVerifier(fixedVerifier{p: auth.Principal{
			Subject: "acme-ops", Account: "acme", Scopes: []string{"admin:*"}, Source: "jwt",
		}}),
		inspect.WithAuthorizer(auth.ScopeAuthorizer{}),
	)

	// Act
	rec := get(t, h, "/api/v1/topics")

	// Assert: the operator-owned "orders" topic must not leak.
	var got []struct {
		Name string `json:"name"`
	}
	decode(t, rec, &got)
	if len(got) != 1 || got[0].Name != "acme.billing" {
		t.Fatalf("tenant saw %v, want only acme.billing", got)
	}
}

func TestTopic_DetailIncludesPerPartitionHighWater(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/topics/orders")

	// Assert
	var got struct {
		Name                string `json:"name"`
		PartitionWatermarks []struct {
			Partition int32 `json:"partition"`
			HighWater int64 `json:"high_water"`
		} `json:"partition_watermarks"`
	}
	decode(t, rec, &got)
	if got.Name != "orders" {
		t.Errorf("name = %q, want orders", got.Name)
	}
	if len(got.PartitionWatermarks) != 2 {
		t.Fatalf("got %d partition watermarks, want 2", len(got.PartitionWatermarks))
	}
	if got.PartitionWatermarks[0].Partition != 0 || got.PartitionWatermarks[0].HighWater != 3 {
		t.Errorf("partition 0 = %+v, want {0 3}", got.PartitionWatermarks[0])
	}
	if got.PartitionWatermarks[1].HighWater != 0 {
		t.Errorf("partition 1 high_water = %d, want 0", got.PartitionWatermarks[1].HighWater)
	}
}

func TestTopic_DetailKeepsThePartitionCountAlongsideTheWatermarks(t *testing.T) {
	// Regression: TopicDetail embeds TopicSummary, whose "partitions"
	// key is the partition *count*. An outer field reusing that key
	// silently wins (encoding/json resolves same-key collisions by
	// depth), dropping the count and making `partitions` a number on
	// /topics but an array on /topics/{topic}. Decode into typed
	// fields so a regression is a decode failure, not a missing value.
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/topics/orders")

	// Assert
	var got struct {
		Partitions          int32             `json:"partitions"`
		PartitionWatermarks []json.RawMessage `json:"partition_watermarks"`
	}
	decode(t, rec, &got)
	if got.Partitions != 2 {
		t.Errorf("partitions (count) = %d, want 2 — the embedded count must survive", got.Partitions)
	}
	if len(got.PartitionWatermarks) != 2 {
		t.Errorf("partition_watermarks has %d entries, want 2", len(got.PartitionWatermarks))
	}
	// And the count key must still decode as a number, matching /topics.
	if containsAny(rec.Body.String(), `"partitions":[`) {
		t.Errorf("partitions must stay a number in the detail view, got an array: %s", rec.Body.String())
	}
}

func TestTopic_UnknownTopicIs404(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/topics/nope")

	// Assert
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404; body = %s", rec.Code, rec.Body.String())
	}
	var got struct {
		Error  string `json:"error"`
		Status int    `json:"status"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("error body is not JSON: %v", err)
	}
	if got.Status != http.StatusNotFound || got.Error == "" {
		t.Errorf("error body = %+v, want status 404 and a message", got)
	}
}

func TestTopic_OtherAccountsTopicIs404NotForbidden(t *testing.T) {
	// A tenant asking for a topic it cannot see must not be able to
	// distinguish "exists but forbidden" from "does not exist" —
	// otherwise the status code is a cross-account existence oracle.
	// Arrange
	h := inspect.NewHandler(seededSource(),
		inspect.WithVerifier(fixedVerifier{p: auth.Principal{
			Subject: "acme-ops", Account: "acme", Scopes: []string{"admin:*"}, Source: "jwt",
		}}),
		inspect.WithAuthorizer(auth.ScopeAuthorizer{}),
	)

	// Act
	rec := get(t, h, "/api/v1/topics/orders")

	// Assert
	if rec.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404; body = %s", rec.Code, rec.Body.String())
	}
}

func TestRecords_EncodesKeysValuesAndHeaders(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/topics/orders/partitions/0/records")

	// Assert
	var got recordsResponse
	decode(t, rec, &got)
	if got.Topic != "orders" || got.Partition != 0 || got.HighWater != 3 {
		t.Errorf("envelope = %+v, want orders/0/hw=3", got)
	}
	if len(got.Records) != 3 {
		t.Fatalf("got %d records, want 3", len(got.Records))
	}

	// Record 0: both key and value present.
	if got.Records[0].KeyB64 == nil || *got.Records[0].KeyB64 != b64("k0") {
		t.Errorf("record 0 key_b64 = %v, want %q", got.Records[0].KeyB64, b64("k0"))
	}
	if got.Records[0].ValueB64 == nil || *got.Records[0].ValueB64 != b64("v0") {
		t.Errorf("record 0 value_b64 = %v, want %q", got.Records[0].ValueB64, b64("v0"))
	}

	// Record 1: absent key must be null, not "" — the UI renders
	// "(no key)" for absent and "(empty)" for a zero-length key, so
	// collapsing the two loses information at the JSON layer.
	if got.Records[1].KeyB64 != nil {
		t.Errorf("record 1 key_b64 = %q, want null for an absent key", *got.Records[1].KeyB64)
	}
	if len(got.Records[1].Headers) != 1 || got.Records[1].Headers[0].Key != "trace" {
		t.Fatalf("record 1 headers = %+v, want one 'trace' header", got.Records[1].Headers)
	}
	if got.Records[1].Headers[0].ValueB64 != b64("abc") {
		t.Errorf("record 1 header value = %q, want %q", got.Records[1].Headers[0].ValueB64, b64("abc"))
	}

	// Record 2: present-but-empty key is "", absent value is null.
	if got.Records[2].KeyB64 == nil || *got.Records[2].KeyB64 != "" {
		t.Errorf("record 2 key_b64 = %v, want \"\" for a present empty key", got.Records[2].KeyB64)
	}
	if got.Records[2].ValueB64 != nil {
		t.Errorf("record 2 value_b64 = %q, want null for an absent value", *got.Records[2].ValueB64)
	}
}

func TestRecords_LimitBoundary(t *testing.T) {
	// The only user-controlled unbounded input on the whole surface.
	// Boundary cases at the cap, not just around it.
	tests := []struct {
		name  string
		query string
		want  int
	}{
		{name: "absent limit uses the default", query: "", want: inspect.DefaultRecordLimit},
		{name: "limit below the cap is honored", query: "?limit=7", want: 7},
		{name: "limit at the cap is honored", query: fmt.Sprintf("?limit=%d", inspect.MaxRecordLimit), want: inspect.MaxRecordLimit},
		{name: "limit above the cap clamps", query: fmt.Sprintf("?limit=%d", inspect.MaxRecordLimit+1), want: inspect.MaxRecordLimit},
		{name: "absurd limit clamps", query: "?limit=99999999", want: inspect.MaxRecordLimit},
		{name: "zero falls back to the default", query: "?limit=0", want: inspect.DefaultRecordLimit},
		{name: "negative falls back to the default", query: "?limit=-5", want: inspect.DefaultRecordLimit},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Arrange
			src := seededSource()
			h := inspect.NewHandler(src)

			// Act
			rec := get(t, h, "/api/v1/topics/orders/partitions/0/records"+tt.query)

			// Assert
			var got recordsResponse
			decode(t, rec, &got)
			if got.Limit != tt.want {
				t.Errorf("limit = %d, want %d", got.Limit, tt.want)
			}
		})
	}
}

func TestRecords_RejectsMalformedPartitionAndFrom(t *testing.T) {
	tests := []struct {
		name   string
		target string
	}{
		{name: "non-numeric partition", target: "/api/v1/topics/orders/partitions/abc/records"},
		{name: "negative partition", target: "/api/v1/topics/orders/partitions/-1/records"},
		{name: "partition beyond the topic's count", target: "/api/v1/topics/orders/partitions/9/records"},
		{name: "non-numeric from", target: "/api/v1/topics/orders/partitions/0/records?from=xyz"},
		{name: "negative from", target: "/api/v1/topics/orders/partitions/0/records?from=-1"},
		{name: "non-numeric limit", target: "/api/v1/topics/orders/partitions/0/records?limit=many"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Arrange
			h := inspect.NewHandler(seededSource())

			// Act
			rec := get(t, h, tt.target)

			// Assert
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want 400; body = %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestRecords_FromOffsetSkipsEarlierRecords(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/topics/orders/partitions/0/records?from=2")

	// Assert
	var got recordsResponse
	decode(t, rec, &got)
	if got.From != 2 {
		t.Errorf("from = %d, want 2", got.From)
	}
	if len(got.Records) != 1 || got.Records[0].Offset != 2 {
		t.Fatalf("got %+v, want a single record at offset 2", got.Records)
	}
}

func TestRecords_UnknownTopicIs404(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/topics/nope/partitions/0/records")

	// Assert
	if rec.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404; body = %s", rec.Code, rec.Body.String())
	}
}

func TestGroups_List(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/groups")

	// Assert
	var got []struct {
		Name        string   `json:"name"`
		Generation  int32    `json:"generation"`
		MemberCount int32    `json:"member_count"`
		Topics      []string `json:"topics"`
	}
	decode(t, rec, &got)
	if len(got) != 1 || got[0].Name != "billing-svc" || got[0].Generation != 4 {
		t.Fatalf("got %+v, want one billing-svc group at generation 4", got)
	}
}

func TestGroups_AbsentManagerReturnsEmptyListNot404(t *testing.T) {
	// Mirrors the wire handler's handleListGroups: a broker without a
	// group manager has no groups, which is an empty list, not an
	// error. The UI renders "no consumer groups", not a failure state.
	// Arrange
	src := seededSource()
	src.noGroupManager = true
	h := inspect.NewHandler(src)

	// Act
	rec := get(t, h, "/api/v1/groups")

	// Assert
	var got []json.RawMessage
	decode(t, rec, &got)
	if len(got) != 0 {
		t.Errorf("got %d groups, want 0", len(got))
	}
	// An empty JSON array, never null — a null breaks `.map` in the UI.
	if body := rec.Body.String(); body != "[]\n" && body != "[]" {
		t.Errorf("body = %q, want an empty JSON array", body)
	}
}

func TestGroup_DetailJoinsCommittedOffsetsToLag(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/groups/billing-svc")

	// Assert
	var got struct {
		Name    string `json:"name"`
		Members []struct {
			MemberID   string `json:"member_id"`
			Partitions []struct {
				Topic     string `json:"topic"`
				Partition int32  `json:"partition"`
			} `json:"partitions"`
		} `json:"members"`
		Offsets []struct {
			Topic     string `json:"topic"`
			Partition int32  `json:"partition"`
			Committed int64  `json:"committed"`
			HighWater int64  `json:"high_water"`
			Lag       int64  `json:"lag"`
		} `json:"offsets"`
	}
	decode(t, rec, &got)
	if got.Name != "billing-svc" {
		t.Errorf("name = %q, want billing-svc", got.Name)
	}
	if len(got.Members) != 1 || got.Members[0].MemberID != "m-1" {
		t.Fatalf("members = %+v, want one m-1", got.Members)
	}
	if len(got.Offsets) != 1 {
		t.Fatalf("offsets = %+v, want one entry", got.Offsets)
	}
	// committed=1, high_water=3 → lag 2. The join is the whole point
	// of the endpoint; a wrong subtraction here is invisible in the UI.
	o := got.Offsets[0]
	if o.Committed != 1 || o.HighWater != 3 || o.Lag != 2 {
		t.Errorf("offset entry = %+v, want committed 1, high_water 3, lag 2", o)
	}
}

func TestGroup_UnknownGroupIs404(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/groups/ghost")

	// Assert
	if rec.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404; body = %s", rec.Code, rec.Body.String())
	}
}

func TestLag(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/lag")

	// Assert
	var got []struct {
		Topic     string `json:"topic"`
		Partition int32  `json:"partition"`
		Group     string `json:"group"`
		Lag       int64  `json:"lag"`
	}
	decode(t, rec, &got)
	if len(got) != 1 || got[0].Group != "billing-svc" || got[0].Lag != 2 {
		t.Fatalf("got %+v, want one billing-svc sample with lag 2", got)
	}
}

func TestClients(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/clients")

	// Assert
	var got []struct {
		ConnID   uint64 `json:"conn_id"`
		ClientID string `json:"client_id,omitempty"`
		Role     string `json:"role"`
	}
	decode(t, rec, &got)
	if len(got) != 2 {
		t.Fatalf("got %d clients, want 2", len(got))
	}
	if got[0].ClientID != "ingest-7" || got[0].Role != server.RoleProducer {
		t.Errorf("client 0 = %+v, want ingest-7 / producer", got[0])
	}
}

func TestClients_FiltersByAccount(t *testing.T) {
	// A tenant must not see another account's connections — remote
	// addresses and client IDs are operational intelligence.
	// Arrange
	h := inspect.NewHandler(seededSource(),
		inspect.WithVerifier(fixedVerifier{p: auth.Principal{
			Subject: "acme-ops", Account: "acme", Scopes: []string{"admin:*"}, Source: "jwt",
		}}),
		inspect.WithAuthorizer(auth.ScopeAuthorizer{}),
	)

	// Act
	rec := get(t, h, "/api/v1/clients")

	// Assert
	var got []struct {
		ConnID  uint64 `json:"conn_id"`
		Account string `json:"account,omitempty"`
	}
	decode(t, rec, &got)
	if len(got) != 1 || got[0].ConnID != 2 {
		t.Fatalf("tenant saw %+v, want only conn 2", got)
	}
}

func TestClients_EmptyWhenNoWireListener(t *testing.T) {
	// Arrange
	src := seededSource()
	src.wireListener = false
	src.clients = nil
	h := inspect.NewHandler(src)

	// Act
	rec := get(t, h, "/api/v1/clients")

	// Assert: an empty list, not a 404 — the endpoint exists, the
	// broker simply has no wire connections to report.
	var got []json.RawMessage
	decode(t, rec, &got)
	if len(got) != 0 {
		t.Errorf("got %d clients, want 0", len(got))
	}
}

func TestNonGETIsMethodNotAllowed(t *testing.T) {
	// GET-only is what makes "read-only" structural rather than a
	// promise in the docs. Every mutating verb must be refused by the
	// router, not by handler-level checks that a new route could forget.
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			// Arrange
			h := inspect.NewHandler(seededSource())
			rec := httptest.NewRecorder()

			// Act
			h.ServeHTTP(rec, httptest.NewRequest(method, "/api/v1/topics", nil))

			// Assert
			if rec.Code != http.StatusMethodNotAllowed {
				t.Errorf("status = %d, want 405", rec.Code)
			}
		})
	}
}

func TestUnknownRouteIs404(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/nonsense")

	// Assert
	if rec.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404", rec.Code)
	}
}

func TestEventStreamRouteAbsentUnlessConfigured(t *testing.T) {
	// A broker with no event bus must not answer /api/v1/events at all,
	// and must not advertise the capability — a client hides the
	// live-updates feature instead of retrying a route that will never
	// exist. Advertising it and then failing is the worse contract.
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	streamRec := get(t, h, "/api/v1/events")
	healthRec := get(t, h, "/api/v1/health")

	// Assert
	if streamRec.Code != http.StatusNotFound {
		t.Errorf("GET /events = %d, want 404 when unconfigured", streamRec.Code)
	}
	var health struct {
		Capabilities []string `json:"capabilities"`
	}
	decode(t, healthRec, &health)
	if contains(health.Capabilities, inspect.CapabilityEvents) {
		t.Errorf("capabilities %v advertises events with no stream configured", health.Capabilities)
	}
}

func TestEventStreamRunsBehindTheSameAuthGate(t *testing.T) {
	// The stream must not be a side door around the gate every other
	// route goes through.
	// Arrange
	var reached bool
	h := inspect.NewHandler(seededSource(),
		inspect.WithVerifier(fixedVerifier{p: auth.Principal{
			Subject: "app", Scopes: []string{"produce:orders"}, Source: "jwt",
		}}),
		inspect.WithAuthorizer(auth.ScopeAuthorizer{}),
		inspect.WithEventStream(func(http.ResponseWriter, *http.Request, auth.Principal) {
			reached = true
		}),
	)

	// Act
	rec := get(t, h, "/api/v1/events")

	// Assert
	if rec.Code != http.StatusForbidden {
		t.Errorf("status = %d, want 403 for a token without the admin scope", rec.Code)
	}
	if reached {
		t.Error("the stream handler ran despite authorization being denied")
	}
}

func TestEventStreamReceivesTheAuthenticatedPrincipal(t *testing.T) {
	// The handler scopes the stream from this Principal, so passing the
	// wrong one would leak across accounts without any visible error.
	// Arrange
	var got auth.Principal
	want := auth.Principal{Subject: "acme-ops", Account: "acme", Scopes: []string{"admin:*"}, Source: "jwt"}
	h := inspect.NewHandler(seededSource(),
		inspect.WithVerifier(fixedVerifier{p: want}),
		inspect.WithAuthorizer(auth.ScopeAuthorizer{}),
		inspect.WithEventStream(func(_ http.ResponseWriter, _ *http.Request, p auth.Principal) {
			got = p
		}),
	)

	// Act
	get(t, h, "/api/v1/events")

	// Assert
	if got.Account != want.Account || got.Subject != want.Subject {
		t.Errorf("stream principal = %+v, want subject %q account %q", got, want.Subject, want.Account)
	}
}

func TestSecurityHeaders(t *testing.T) {
	// Arrange
	h := inspect.NewHandler(seededSource())

	// Act
	rec := get(t, h, "/api/v1/health")

	// Assert
	wantHeaders := map[string]string{
		"Content-Type":           "application/json",
		"X-Content-Type-Options": "nosniff",
		"Cache-Control":          "no-store",
	}
	for k, want := range wantHeaders {
		if got := rec.Header().Get(k); got != want {
			t.Errorf("header %s = %q, want %q", k, got, want)
		}
	}
}

func TestAuth_RejectsMissingAndMalformedCredentials(t *testing.T) {
	tests := []struct {
		name   string
		header string
	}{
		{name: "no Authorization header", header: ""},
		{name: "wrong scheme", header: "Basic abc"},
		{name: "bearer with empty token", header: "Bearer "},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Arrange
			h := inspect.NewHandler(seededSource(),
				inspect.WithVerifier(rejectingVerifier{}),
				inspect.WithAuthorizer(auth.ScopeAuthorizer{}),
			)
			req := httptest.NewRequest(http.MethodGet, "/api/v1/topics", nil)
			if tt.header != "" {
				req.Header.Set("Authorization", tt.header)
			}
			rec := httptest.NewRecorder()

			// Act
			h.ServeHTTP(rec, req)

			// Assert
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("status = %d, want 401; body = %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestAuth_RequiresTheAdminScope(t *testing.T) {
	// Arrange: authenticated, but scoped only to produce.
	h := inspect.NewHandler(seededSource(),
		inspect.WithVerifier(fixedVerifier{p: auth.Principal{
			Subject: "app", Scopes: []string{"produce:orders"}, Source: "jwt",
		}}),
		inspect.WithAuthorizer(auth.ScopeAuthorizer{}),
	)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/topics", nil)
	req.Header.Set("Authorization", "Bearer token")
	rec := httptest.NewRecorder()

	// Act
	h.ServeHTTP(rec, req)

	// Assert
	if rec.Code != http.StatusForbidden {
		t.Errorf("status = %d, want 403; body = %s", rec.Code, rec.Body.String())
	}
}

func TestAuth_PerTopicScopeIsEnforcedOnPerTopicRoutes(t *testing.T) {
	// admin:orders must reach orders and be refused on acme.billing.
	// Passing the topic as the authorization resource is what makes a
	// narrowly-scoped operator token actually narrow.
	tests := []struct {
		name   string
		target string
		want   int
	}{
		{name: "in-scope topic", target: "/api/v1/topics/orders", want: http.StatusOK},
		{name: "out-of-scope topic", target: "/api/v1/topics/acme.billing", want: http.StatusForbidden},
		{name: "out-of-scope records", target: "/api/v1/topics/acme.billing/partitions/0/records", want: http.StatusForbidden},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Arrange
			h := inspect.NewHandler(seededSource(),
				inspect.WithVerifier(fixedVerifier{p: auth.Principal{
					Subject: "ops", Scopes: []string{"admin:orders"}, Source: "jwt",
				}}),
				inspect.WithAuthorizer(auth.ScopeAuthorizer{}),
			)
			req := httptest.NewRequest(http.MethodGet, tt.target, nil)
			req.Header.Set("Authorization", "Bearer token")
			rec := httptest.NewRecorder()

			// Act
			h.ServeHTTP(rec, req)

			// Assert
			if rec.Code != tt.want {
				t.Errorf("status = %d, want %d; body = %s", rec.Code, tt.want, rec.Body.String())
			}
		})
	}
}

func TestErrorBodiesCarryNoInternalDetail(t *testing.T) {
	// A read failure must not leak the underlying error text — storage
	// paths and wrapped sentinel chains are internal detail.
	// Arrange
	src := seededSource()
	src.readErr = fmt.Errorf("open /var/lib/holocron/orders/0/00000000.seg: permission denied")
	h := inspect.NewHandler(src)

	// Act
	rec := get(t, h, "/api/v1/topics/orders/partitions/0/records")

	// Assert
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body = %s", rec.Code, rec.Body.String())
	}
	if body := rec.Body.String(); containsAny(body, "/var/lib", "permission denied") {
		t.Errorf("error body leaks internal detail: %s", body)
	}
}

// --- helpers ---

type recordsResponse struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	HighWater int64  `json:"high_water"`
	From      int64  `json:"from"`
	Limit     int    `json:"limit"`
	Records   []struct {
		Offset    int64   `json:"offset"`
		Timestamp int64   `json:"timestamp"`
		KeyB64    *string `json:"key_b64"`
		ValueB64  *string `json:"value_b64"`
		Headers   []struct {
			Key      string `json:"key"`
			ValueB64 string `json:"value_b64"`
		} `json:"headers"`
	} `json:"records"`
}

// fixedVerifier accepts any credential and returns a canned Principal.
type fixedVerifier struct{ p auth.Principal }

func (v fixedVerifier) Verify(auth.Credential) (auth.Principal, error) { return v.p, nil }

// rejectingVerifier refuses every credential.
type rejectingVerifier struct{}

func (rejectingVerifier) Verify(auth.Credential) (auth.Principal, error) {
	return auth.Principal{}, fmt.Errorf("nope")
}

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func contains(haystack []string, needle string) bool {
	for _, h := range haystack {
		if h == needle {
			return true
		}
	}
	return false
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
	}
	return false
}
