package embed_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/proto"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// Acceptance tests for the read-only inspection API exposed by
// ListenAdmin. These drive real HTTP against a real broker — the
// handler-level behaviour is covered against a fake Source in
// broker/internal/inspect; what is proved here is that the adapter
// wires the real broker's state to it.
//
// Kept in their own file rather than appended to embed_test.go
// (already ~3000 lines), matching the per-topic layout the package
// already uses for account_*, authz_*, and pubsub_* tests.

// startAdminBroker returns a memory broker with one topic and a bound
// admin API, plus the API's base URL.
func startAdminBroker(t *testing.T, topic string, partitions int32, opts ...embed.AdminOption) (*embed.Broker, string) {
	t.Helper()
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	if topic != "" {
		if err := b.CreateTopic(embed.TopicSpec{Name: topic, PartitionCount: partitions}); err != nil {
			t.Fatalf("CreateTopic: %v", err)
		}
	}
	addr, err := b.ListenAdmin("127.0.0.1:0", opts...)
	if err != nil {
		t.Fatalf("ListenAdmin: %v", err)
	}
	return b, "http://" + addr
}

// getJSON performs a GET and decodes a 200 body into v. Any non-200
// fails the test with the body attached.
func getJSON(t *testing.T, url string, v any) {
	t.Helper()
	body, code := getRaw(t, url, "")
	if code != http.StatusOK {
		t.Fatalf("GET %s: status %d, body %s", url, code, body)
	}
	if v != nil {
		if err := json.Unmarshal([]byte(body), v); err != nil {
			t.Fatalf("GET %s: decode: %v; body %s", url, err, body)
		}
	}
}

// getRaw performs a GET with an optional bearer token and returns the
// body and status code.
func getRaw(t *testing.T, url, token string) (string, int) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("NewRequest %s: %v", url, err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", url, err)
	}
	return string(body), resp.StatusCode
}

func TestEmbed_ListenAdmin_ServesTopicsAndWatermarks(t *testing.T) {
	// Arrange
	b, base := startAdminBroker(t, "events", 2)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 0; i < 3; i++ {
		if _, err := b.Transport().Publish(ctx,
			proto.PartitionRef{Topic: "events", Index: 0},
			proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}

	// Act
	var list []struct {
		Name       string `json:"name"`
		Partitions int32  `json:"partitions"`
	}
	getJSON(t, base+"/api/v1/topics", &list)

	var detail struct {
		Name                string `json:"name"`
		Partitions          int32  `json:"partitions"`
		PartitionWatermarks []struct {
			Partition int32 `json:"partition"`
			HighWater int64 `json:"high_water"`
		} `json:"partition_watermarks"`
	}
	getJSON(t, base+"/api/v1/topics/events", &detail)

	// Assert
	if len(list) != 1 || list[0].Name != "events" || list[0].Partitions != 2 {
		t.Fatalf("topics = %+v, want one events topic with 2 partitions", list)
	}
	if detail.Partitions != 2 {
		t.Errorf("detail partition count = %d, want 2", detail.Partitions)
	}
	if len(detail.PartitionWatermarks) != 2 {
		t.Fatalf("detail watermarks = %+v, want 2", detail.PartitionWatermarks)
	}
	if detail.PartitionWatermarks[0].HighWater != 3 {
		t.Errorf("partition 0 high_water = %d, want 3", detail.PartitionWatermarks[0].HighWater)
	}
	if detail.PartitionWatermarks[1].HighWater != 0 {
		t.Errorf("partition 1 high_water = %d, want 0", detail.PartitionWatermarks[1].HighWater)
	}
}

func TestEmbed_ListenAdmin_RecordsRoundTripThroughBase64(t *testing.T) {
	// Arrange
	b, base := startAdminBroker(t, "events", 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := b.Transport().Publish(ctx,
		proto.PartitionRef{Topic: "events", Index: 0},
		proto.Record{
			Key:     []byte("order-42"),
			Value:   []byte(`{"total":99}`),
			Headers: []proto.Header{{Key: "trace", Value: []byte("xyz")}},
		}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act
	var page struct {
		Topic     string `json:"topic"`
		HighWater int64  `json:"high_water"`
		Limit     int    `json:"limit"`
		Records   []struct {
			Offset   int64   `json:"offset"`
			KeyB64   *string `json:"key_b64"`
			ValueB64 *string `json:"value_b64"`
			Headers  []struct {
				Key      string `json:"key"`
				ValueB64 string `json:"value_b64"`
			} `json:"headers"`
		} `json:"records"`
	}
	getJSON(t, base+"/api/v1/topics/events/partitions/0/records", &page)

	// Assert
	if page.HighWater != 1 {
		t.Errorf("high_water = %d, want 1", page.HighWater)
	}
	if len(page.Records) != 1 {
		t.Fatalf("got %d records, want 1", len(page.Records))
	}
	rec := page.Records[0]
	if rec.KeyB64 == nil || decodeB64(t, *rec.KeyB64) != "order-42" {
		t.Errorf("key = %v, want order-42", rec.KeyB64)
	}
	if rec.ValueB64 == nil || decodeB64(t, *rec.ValueB64) != `{"total":99}` {
		t.Errorf("value = %v, want the JSON payload", rec.ValueB64)
	}
	if len(rec.Headers) != 1 || rec.Headers[0].Key != "trace" ||
		decodeB64(t, rec.Headers[0].ValueB64) != "xyz" {
		t.Errorf("headers = %+v, want one trace=xyz", rec.Headers)
	}
}

// TestEmbed_ListenAdmin_ClientsShowsProducer is the test this whole
// capability exists for: before the connection registry, a producer
// was invisible to every observability surface the broker had. It
// drives a real network dial through the SDK (not the in-process
// transport, which never enters serveConn) so the registry is
// genuinely exercised end to end.
func TestEmbed_ListenAdmin_ReadAtOrBeyondHighWaterReturnsAnEmptyPage(t *testing.T) {
	// A tailing client polls from=high_water on every refresh, so this
	// is the single most frequently requested read on the whole API.
	// It must be an empty 200, never a 404 or an error — if a storage
	// change ever makes it an error, tailing breaks silently and this
	// test is the only thing that would catch it.
	// Arrange
	b, base := startAdminBroker(t, "events", 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := b.Transport().Publish(ctx,
		proto.PartitionRef{Topic: "events", Index: 0},
		proto.Record{Value: []byte("x")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	for _, from := range []string{"1", "2", "9999"} {
		t.Run("from="+from, func(t *testing.T) {
			// Act
			var page struct {
				HighWater int64             `json:"high_water"`
				From      int64             `json:"from"`
				Records   []json.RawMessage `json:"records"`
			}
			getJSON(t, base+"/api/v1/topics/events/partitions/0/records?from="+from, &page)

			// Assert
			if page.HighWater != 1 {
				t.Errorf("high_water = %d, want 1", page.HighWater)
			}
			if len(page.Records) != 0 {
				t.Errorf("got %d records, want 0", len(page.Records))
			}
		})
	}
}

func TestEmbed_ListenAdmin_ClientsShowsProducer(t *testing.T) {
	// Arrange
	b, base := startAdminBroker(t, "events", 1)
	wireAddr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	tr, err := holocronnet.Dial(wireAddr, holocronnet.WithClientID("orders-ingest-7"))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = tr.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := tr.Publish(ctx,
		proto.PartitionRef{Topic: "events", Index: 0},
		proto.Record{Value: []byte("hello")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act
	var clients []struct {
		ConnID          uint64 `json:"conn_id"`
		ClientID        string `json:"client_id"`
		RemoteAddr      string `json:"remote_addr"`
		Role            string `json:"role"`
		ProduceRequests uint64 `json:"produce_requests"`
	}
	getJSON(t, base+"/api/v1/clients", &clients)

	// Assert
	if len(clients) != 1 {
		t.Fatalf("got %d clients, want 1: %+v", len(clients), clients)
	}
	c := clients[0]
	if c.ClientID != "orders-ingest-7" {
		t.Errorf("client_id = %q, want orders-ingest-7", c.ClientID)
	}
	if c.Role != "producer" {
		t.Errorf("role = %q, want producer", c.Role)
	}
	if c.ProduceRequests == 0 {
		t.Error("produce_requests = 0, want at least 1")
	}
	if c.RemoteAddr == "" {
		t.Error("remote_addr is empty")
	}
}

func TestEmbed_ListenAdmin_ReportsEmptyClientsWithoutAWireListener(t *testing.T) {
	// An embedded broker that never called Listen has no connection
	// registry. The endpoint must still answer with an empty list and
	// the capability must be withheld, so a dashboard hides the view
	// rather than rendering a permanently empty table.
	// Arrange
	_, base := startAdminBroker(t, "events", 1)

	// Act
	var clients []json.RawMessage
	getJSON(t, base+"/api/v1/clients", &clients)

	var health struct {
		Capabilities []string `json:"capabilities"`
	}
	getJSON(t, base+"/api/v1/health", &health)

	var overview struct {
		WireListener bool `json:"wire_listener"`
	}
	getJSON(t, base+"/api/v1/overview", &overview)

	// Assert
	if len(clients) != 0 {
		t.Errorf("got %d clients, want 0", len(clients))
	}
	if overview.WireListener {
		t.Error("wire_listener = true without a Listen call")
	}
	for _, c := range health.Capabilities {
		if c == "clients" {
			t.Errorf("capabilities %v advertises clients without a wire listener", health.Capabilities)
		}
	}
}

func TestEmbed_ListenAdmin_RequiresAuthWhenVerifierSet(t *testing.T) {
	// Arrange
	pub, priv := mustEd25519Keypair(t)
	token := mustIssueJWT(t, priv, auth.Claims{
		Subject: "ops",
		Scopes:  []string{"admin:*"},
		Expires: time.Now().Add(time.Hour).Unix(),
	})
	_, base := startAdminBroker(t, "events", 1,
		embed.WithAdminAuthVerifier(auth.NewEd25519Verifier(pub)))

	tests := []struct {
		name  string
		token string
		want  int
	}{
		{name: "no credential", token: "", want: http.StatusUnauthorized},
		{name: "garbage token", token: "not-a-jwt", want: http.StatusUnauthorized},
		{name: "valid admin token", token: string(token), want: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Act
			body, code := getRaw(t, base+"/api/v1/topics", tt.token)

			// Assert
			if code != tt.want {
				t.Errorf("status = %d, want %d; body %s", code, tt.want, body)
			}
		})
	}
}

func TestEmbed_ListenAdmin_DeniesTokenWithoutAdminScope(t *testing.T) {
	// Arrange
	pub, priv := mustEd25519Keypair(t)
	token := mustIssueJWT(t, priv, auth.Claims{
		Subject: "app",
		Scopes:  []string{"produce:events"},
		Expires: time.Now().Add(time.Hour).Unix(),
	})
	_, base := startAdminBroker(t, "events", 1,
		embed.WithAdminAuthVerifier(auth.NewEd25519Verifier(pub)))

	// Act
	body, code := getRaw(t, base+"/api/v1/topics", string(token))

	// Assert
	if code != http.StatusForbidden {
		t.Errorf("status = %d, want 403; body %s", code, body)
	}
}

func TestEmbed_ListenAdmin_DoesNotAffectMetrics(t *testing.T) {
	// The payload-reading routes must not appear on :9093, which
	// operators have already firewalled open as an unauthenticated
	// scrape port. Serving /records there would hand every existing
	// deployment an exfiltration path with no config change.
	// Arrange
	b, adminBase := startAdminBroker(t, "events", 1)
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	metricsBase := "http://" + metricsAddr

	// Act / Assert — metrics still serves /metrics.
	if _, code := getRaw(t, metricsBase+"/metrics", ""); code != http.StatusOK {
		t.Errorf("GET metrics /metrics: status %d, want 200", code)
	}
	// The inspection API is absent from the metrics port.
	for _, path := range []string{"/api/v1/topics", "/api/v1/topics/events/partitions/0/records"} {
		if _, code := getRaw(t, metricsBase+path, ""); code != http.StatusNotFound {
			t.Errorf("GET metrics %s: status %d, want 404", path, code)
		}
	}
	// And /metrics is absent from the admin port.
	if _, code := getRaw(t, adminBase+"/metrics", ""); code != http.StatusNotFound {
		t.Errorf("GET admin /metrics: status %d, want 404", code)
	}
}

func TestEmbed_ListenAdmin_TwiceErrors(t *testing.T) {
	// Arrange
	b, _ := startAdminBroker(t, "events", 1)

	// Act
	_, err := b.ListenAdmin("127.0.0.1:0")

	// Assert
	if err == nil {
		t.Fatal("second ListenAdmin must fail")
	}
}

func TestEmbed_ListenAdmin_OnClosedBrokerErrors(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Act
	_, err := b.ListenAdmin("127.0.0.1:0")

	// Assert
	if err == nil {
		t.Fatal("ListenAdmin on a closed broker must fail")
	}
}

func TestEmbed_ListenAdmin_StopsServingAfterClose(t *testing.T) {
	// Arrange
	b, base := startAdminBroker(t, "events", 1)
	if _, code := getRaw(t, base+"/api/v1/health", ""); code != http.StatusOK {
		t.Fatalf("precondition: admin API not serving")
	}

	// Act
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Assert — the listener is torn down, so the request fails at the
	// transport rather than returning a status.
	// The transport error is the assertion here; the body is closed
	// on the unexpected-success path below.
	resp, err := http.Get(base + "/api/v1/health")
	if err == nil {
		_ = resp.Body.Close()
		t.Errorf("admin API still serving after Close (status %d)", resp.StatusCode)
	}
}

func TestEmbed_ListenAdmin_GroupsAndLagAreEmptyArraysOnAFreshBroker(t *testing.T) {
	// Arrange
	b, base := startAdminBroker(t, "events", 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 0; i < 3; i++ {
		if _, err := b.Transport().Publish(ctx,
			proto.PartitionRef{Topic: "events", Index: 0},
			proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}

	// Act — before any consumer exists, groups is an empty array, not
	// an error or a null.
	body, code := getRaw(t, base+"/api/v1/groups", "")
	if code != http.StatusOK {
		t.Fatalf("GET /groups: status %d, body %s", code, body)
	}

	// Assert
	var groupList []json.RawMessage
	if err := json.Unmarshal([]byte(body), &groupList); err != nil {
		t.Fatalf("groups body is not a JSON array: %v; body %s", err, body)
	}
	if len(groupList) != 0 {
		t.Errorf("got %d groups on a fresh broker, want 0", len(groupList))
	}

	// /lag is likewise an array rather than null so a client can map
	// over it unconditionally.
	var lag []json.RawMessage
	getJSON(t, base+"/api/v1/lag", &lag)
}

func decodeB64(t *testing.T, s string) string {
	t.Helper()
	raw, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		t.Fatalf("base64 decode %q: %v", s, err)
	}
	return string(raw)
}
