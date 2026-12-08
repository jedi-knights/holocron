package embed_test

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// Two event kinds a dashboard cannot poll for: connection churn and
// group rebalances.
//
// client.activity is a rollup on the existing 1 Hz activity tick, not
// one event per connection. The bus holds 64 slots and drops on full,
// so a reconnect storm emitting per-connection events would evict
// topic.activity for every subscriber. One event per tick is bounded
// regardless of churn, and a UI renders a count anyway.

// nested returns a nested object field from an SSE frame's payload.
func nested(t *testing.T, ev sseEvent, key string) map[string]any {
	t.Helper()
	raw, ok := ev.data[key]
	if !ok {
		t.Fatalf("event %q has no %q field; payload: %v", ev.name, key, ev.data)
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("event %q field %q is %T, want object", ev.name, key, raw)
	}
	return obj
}

// num reads a JSON number field, failing if it is absent. Absent must
// not read as zero: "no connections opened" and "this kind does not
// report connections" are different facts.
func num(t *testing.T, obj map[string]any, key string) int64 {
	t.Helper()
	raw, ok := obj[key]
	if !ok {
		t.Fatalf("field %q absent; object: %v", key, obj)
	}
	f, ok := raw.(float64)
	if !ok {
		t.Fatalf("field %q is %T, want number", key, raw)
	}
	return int64(f)
}

// openConn dials and forces the connection to be established.
//
// holocronnet.Dial does no I/O at all — it builds a Transport and
// connects lazily on the first RPC — so a test that only dials counts
// zero connections and the churn assertions all read zero. ListTopics
// is the cheapest read-only op that makes the connection real.
func openConn(t *testing.T, addr string) *holocronnet.Transport {
	t.Helper()
	tr, err := holocronnet.Dial(addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	if _, err := tr.ListTopics(context.Background()); err != nil {
		t.Fatalf("establish connection to %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

// waitForOpenConns blocks until the broker reports want open wire
// connections. A client-side Close returns before the server's accept
// goroutine has noticed the half-close and run its cleanup, so a test
// that flushes immediately after Close races the disconnect accounting.
// The open-connections gauge is the observable the broker already
// publishes, so polling it needs no new test seam.
func waitForOpenConns(t *testing.T, metricsAddr string, want int) {
	t.Helper()
	const want_ = "holocron_broker_connections_open "
	deadline := time.Now().Add(5 * time.Second)
	var last string
	for time.Now().Before(deadline) {
		body, code := getRaw(t, "http://"+metricsAddr+"/metrics", "")
		if code != http.StatusOK {
			t.Fatalf("GET /metrics: status %d", code)
		}
		for _, line := range strings.Split(body, "\n") {
			if strings.HasPrefix(line, want_) {
				last = strings.TrimSpace(strings.TrimPrefix(line, want_))
				break
			}
		}
		if last == strconv.Itoa(want) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("open connections still %q after 5s, want %d", last, want)
}

func TestEmbed_ClientActivityReportsConnectionChurn(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	wireAddr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	res := startFiltered(t, metricsAddr, "kind=client.activity", 1)

	// Act — two connections open, and stay open across the flush.
	for i := 0; i < 2; i++ {
		openConn(t, wireAddr)
	}
	b.FlushActivity()

	// Assert
	evs := await(t, res)
	clients := nested(t, evs[0], "clients")
	if got := num(t, clients, "connected"); got != 2 {
		t.Errorf("connected = %d, want 2", got)
	}
	if got := num(t, clients, "disconnected"); got != 0 {
		t.Errorf("disconnected = %d, want 0", got)
	}
	if got := num(t, clients, "open"); got != 2 {
		t.Errorf("open = %d, want 2", got)
	}
}

func TestEmbed_ClientActivityReportsDisconnects(t *testing.T) {
	// A disconnect-only window must still report connected:0 rather
	// than omitting the field — a UI cannot tell an omitted count from
	// a zero one.
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	wireAddr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}

	// Open and close before subscribing, then drain that window so the
	// connect is accounted for and only the close is left to report.
	tr := openConn(t, wireAddr)
	b.FlushActivity()

	res := startFiltered(t, metricsAddr, "kind=client.activity", 1)

	// Act
	if err := tr.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	waitForOpenConns(t, metricsAddr, 0)
	b.FlushActivity()

	// Assert
	evs := await(t, res)
	clients := nested(t, evs[0], "clients")
	if got := num(t, clients, "connected"); got != 0 {
		t.Errorf("connected = %d, want 0", got)
	}
	if got := num(t, clients, "disconnected"); got != 1 {
		t.Errorf("disconnected = %d, want 1", got)
	}
	if got := num(t, clients, "open"); got != 0 {
		t.Errorf("open = %d, want 0", got)
	}
}

func TestEmbed_ClientActivityIsOneEventPerTickRegardlessOfChurn(t *testing.T) {
	// The whole reason this is a rollup. Ten connections must produce
	// one frame, not ten, or a reconnect storm evicts every other
	// subscriber's events from the 64-slot bus.
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	wireAddr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	// Ask for two frames: one from the churn flush, one from a second
	// flush after a single extra connection. If churn emitted per
	// connection, the first ten would fill this before the sentinel.
	res := startFiltered(t, metricsAddr, "kind=client.activity", 2)

	// Act
	for i := 0; i < 10; i++ {
		openConn(t, wireAddr)
	}
	b.FlushActivity()
	openConn(t, wireAddr) // the sentinel
	b.FlushActivity()

	// Assert — exactly two frames, and the second reports the single
	// sentinel rather than a continuation of the ten.
	evs := await(t, res)
	if got := num(t, nested(t, evs[0], "clients"), "connected"); got != 10 {
		t.Errorf("first frame connected = %d, want 10", got)
	}
	if got := num(t, nested(t, evs[1], "clients"), "connected"); got != 1 {
		t.Errorf("second frame connected = %d, want 1 (counts must be per-window deltas)", got)
	}
	if got := num(t, nested(t, evs[1], "clients"), "open"); got != 11 {
		t.Errorf("second frame open = %d, want 11 (open is a level, not a delta)", got)
	}
}

func TestEmbed_ClientActivityIsSilentWithoutChurn(t *testing.T) {
	// A quiet broker emits nothing, matching topic.activity. Otherwise
	// every idle broker ships one event per second forever.
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	wireAddr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	res := startFiltered(t, metricsAddr, "kind=client.activity", 1)

	// Act — a flush with no churn at all, then one real connection so
	// the stream has something to deliver and the test terminates.
	b.FlushActivity()
	openConn(t, wireAddr)
	b.FlushActivity()

	// Assert — the only frame is the one carrying the connection. The
	// churn-free flush produced nothing.
	evs := await(t, res)
	if got := num(t, nested(t, evs[0], "clients"), "connected"); got != 1 {
		t.Errorf("connected = %d, want 1; a churn-free tick emitted an event", got)
	}
}

func TestEmbed_ClientActivityIsNotVisibleToATenant(t *testing.T) {
	// Connection counts are broker-wide: they aggregate every account,
	// so there is no account to attribute them to and a tenant must not
	// receive them. The empty Account makes AccountVisible reject them
	// for any scoped principal, which is the behaviour we want — this
	// test pins it so a later "stamp an account on every event" change
	// cannot quietly turn it into a cross-tenant disclosure.
	// Arrange
	pub, priv := mustEd25519Keypair(t)
	tenant := string(mustIssueJWT(t, priv, auth.Claims{
		Subject: "acme-ops",
		Account: "acme",
		Scopes:  []string{"admin:*"},
		Expires: time.Now().Add(time.Hour).Unix(),
	}))
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	wireAddr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	adminAddr, err := b.ListenAdmin("127.0.0.1:0",
		embed.WithAdminAuthVerifier(auth.NewEd25519Verifier(pub)))
	if err != nil {
		t.Fatalf("ListenAdmin: %v", err)
	}
	// The tenant watches everything it is allowed to see. The first
	// frame it receives must be its own topic, not the churn rollup.
	res := startStream(t, "http://"+adminAddr+"/api/v1/events", tenant, 1)

	// Act — churn first, then a topic the tenant owns.
	openConn(t, wireAddr)
	b.FlushActivity()
	if err := b.CreateTopic(embed.TopicSpec{Name: "acme.orders", PartitionCount: 1, Account: "acme"}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	// Assert
	evs := await(t, res)
	if evs[0].name == "client.activity" {
		t.Fatalf("tenant received broker-wide connection counts: %v", evs[0].data)
	}
	if evs[0].name != "topic.created" {
		t.Errorf("first event = %q, want topic.created", evs[0].name)
	}
}

func TestEmbed_GroupRebalancedFiresWhenTheGenerationAdvances(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	if err := b.CreateTopic(embed.TopicSpec{Name: "orders", PartitionCount: 2}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	res := startFiltered(t, metricsAddr, "kind=group.rebalanced", 1)

	// Act
	c, err := sdk.NewConsumer(b.Transport(), sdk.WithGroup("fulfilment"))
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.Subscribe(context.Background(), "orders", 0); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Assert
	evs := await(t, res)
	r := nested(t, evs[0], "rebalance")
	if got, _ := r["group"].(string); got != "fulfilment" {
		t.Errorf("group = %q, want fulfilment", got)
	}
	if got := num(t, r, "generation"); got != 1 {
		t.Errorf("generation = %d, want 1", got)
	}
	if got := num(t, r, "member_count"); got != 1 {
		t.Errorf("member_count = %d, want 1", got)
	}
}

func TestEmbed_GroupRebalancedCarriesNoTopicField(t *testing.T) {
	// A group spans topics, so there is no single topic to report. The
	// field must be absent rather than empty-but-present: a ?topic=
	// filter would otherwise have to decide what "" matches, and a UI
	// keying rows on topic would render a blank one.
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	if err := b.CreateTopic(embed.TopicSpec{Name: "orders", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	res := startFiltered(t, metricsAddr, "kind=group.rebalanced", 1)

	// Act
	c, err := sdk.NewConsumer(b.Transport(), sdk.WithGroup("g"))
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.Subscribe(context.Background(), "orders", 0); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Assert
	evs := await(t, res)
	if topic, present := evs[0].data["topic"]; present {
		t.Errorf("group.rebalanced carries topic=%v; want the field absent", topic)
	}
}
