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
)

// Query filtering on the event stream: ?topic=, ?kind=, and ?account=,
// each repeatable. Values within one parameter are OR'd; the parameters
// are AND'd together.
//
// The load-bearing property is that a query filter can only ever NARROW
// what the caller already sees. ?account= is a convenience for an
// operator watching one tenant — it must never be a way for a tenant to
// read another account's events.

// startFiltered subscribes to the metrics-port stream with a query.
func startFiltered(t *testing.T, addr, query string, want int) <-chan sseResult {
	t.Helper()
	return startStream(t, "http://"+addr+"/events?"+query, "", want)
}

func TestEmbed_EventsFilterByTopic(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	res := startFiltered(t, metricsAddr, "topic=wanted", 1)

	// Act — the unwanted topic first, so a missing filter shows up as
	// the wrong first frame rather than merely an extra one.
	for _, name := range []string{"ignored", "wanted"} {
		if err := b.CreateTopic(embed.TopicSpec{Name: name, PartitionCount: 1}); err != nil {
			t.Fatalf("CreateTopic %s: %v", name, err)
		}
	}

	// Assert
	evs := await(t, res)
	for _, topic := range topicsOf(evs) {
		if topic != "wanted" {
			t.Errorf("filter leaked topic %q; got %v", topic, topicsOf(evs))
		}
	}
}

func TestEmbed_EventsFilterTopicIsRepeatable(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	res := startFiltered(t, metricsAddr, "topic=alpha&topic=beta", 2)

	// Act
	for _, name := range []string{"gamma", "alpha", "beta"} {
		if err := b.CreateTopic(embed.TopicSpec{Name: name, PartitionCount: 1}); err != nil {
			t.Fatalf("CreateTopic %s: %v", name, err)
		}
	}

	// Assert — both listed topics arrive, the unlisted one never does.
	evs := await(t, res)
	got := topicsOf(evs)
	if len(got) != 2 || got[0] != "alpha" || got[1] != "beta" {
		t.Errorf("topics = %v, want [alpha beta]", got)
	}
}

func TestEmbed_EventsFilterByKind(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	res := startFiltered(t, metricsAddr, "kind=topic.deleted", 1)

	// Act — a create and an update precede the delete; only the delete
	// may arrive.
	if err := b.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if err := b.UpdateTopicConfig("events", 60000, 4096); err != nil {
		t.Fatalf("UpdateTopicConfig: %v", err)
	}
	if err := b.DeleteTopic("events"); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}

	// Assert
	evs := await(t, res)
	if evs[0].name != "topic.deleted" {
		t.Errorf("first event = %q, want topic.deleted", evs[0].name)
	}
}

func TestEmbed_EventsFilterCombinesDimensionsWithAnd(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	res := startFiltered(t, metricsAddr, "topic=target&kind=topic.deleted", 1)

	// Act — right kind wrong topic, then right topic wrong kind, then
	// the one match. Only the last may arrive.
	for _, name := range []string{"other", "target"} {
		if err := b.CreateTopic(embed.TopicSpec{Name: name, PartitionCount: 1}); err != nil {
			t.Fatalf("CreateTopic %s: %v", name, err)
		}
	}
	if err := b.DeleteTopic("other"); err != nil {
		t.Fatalf("DeleteTopic other: %v", err)
	}
	if err := b.DeleteTopic("target"); err != nil {
		t.Fatalf("DeleteTopic target: %v", err)
	}

	// Assert
	evs := await(t, res)
	if evs[0].name != "topic.deleted" {
		t.Errorf("kind = %q, want topic.deleted", evs[0].name)
	}
	if got := topicsOf(evs)[0]; got != "target" {
		t.Errorf("topic = %q, want target", got)
	}
}

// TestEmbed_EventsAccountFilterCannotWidenATenantsView is the security
// test for this feature. A tenant passing ?account= for another
// account must not receive that account's events: the query intersects
// with the caller's scope, it does not replace it.
//
// The assertion does not rest on a timeout. A second, unfiltered
// subscription belonging to the same tenant confirms the bus actually
// delivered during the window — so "the filtered stream saw nothing" is
// evidence of filtering, not of a stream that was never live.
func TestEmbed_EventsAccountFilterCannotWidenATenantsView(t *testing.T) {
	// Arrange
	pub, priv := mustEd25519Keypair(t)
	token := string(mustIssueJWT(t, priv, auth.Claims{
		Subject: "acme-ops",
		Account: "acme",
		Scopes:  []string{"admin:*"},
		Expires: time.Now().Add(time.Hour).Unix(),
	}))
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	adminAddr, err := b.ListenAdmin("127.0.0.1:0",
		embed.WithAdminAuthVerifier(auth.NewEd25519Verifier(pub)))
	if err != nil {
		t.Fatalf("ListenAdmin: %v", err)
	}

	// The tenant explicitly asks for another account's events. Its own
	// scope is "acme", so the intersection is empty and this stream
	// must stay silent. Bound it separately: it is expected to end on
	// its own deadline, not on a frame.
	leakCtx, cancelLeak := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(cancelLeak)
	leakReady := make(chan struct{})
	leaked := make(chan sseResult, 1)
	go func() {
		leaked <- readSSEStream(leakCtx,
			"http://"+adminAddr+"/api/v1/events?account=other", token, 1, leakReady)
	}()
	select {
	case <-leakReady:
	case r := <-leaked:
		t.Fatalf("filtered stream failed before opening: %v", r.err)
	case <-time.After(5 * time.Second):
		t.Fatal("filtered stream did not open within 5s")
	}

	// The witness: same tenant, no query filter, so it sees acme's own
	// events and tells us delivery happened.
	witness := startStream(t, "http://"+adminAddr+"/api/v1/events", token, 1)

	// Act — the other account's topic first, then the tenant's own.
	if err := b.CreateTopic(embed.TopicSpec{Name: "other.secret", PartitionCount: 1, Account: "other"}); err != nil {
		t.Fatalf("CreateTopic other: %v", err)
	}
	if err := b.CreateTopic(embed.TopicSpec{Name: "acme.orders", PartitionCount: 1, Account: "acme"}); err != nil {
		t.Fatalf("CreateTopic acme: %v", err)
	}

	// Assert — the witness proves both events have been fanned out.
	if got := topicsOf(await(t, witness)); got[0] != "acme.orders" {
		t.Fatalf("witness first topic = %q, want acme.orders", got[0])
	}
	// The filtered stream now ends on its deadline with nothing, since
	// neither event survives acme-scope AND account=other.
	r := <-leaked
	for _, ev := range r.events {
		t.Errorf("tenant read an event through ?account=other: kind=%s topic=%v",
			ev.name, ev.data["topic"])
	}
}

func TestEmbed_EventsAccountFilterNarrowsForAnOperator(t *testing.T) {
	// The legitimate use: an operator watching one tenant.
	// Arrange
	pub, priv := mustEd25519Keypair(t)
	token := mustIssueJWT(t, priv, auth.Claims{
		Subject: "ops",
		Scopes:  []string{"admin:*"},
		Expires: time.Now().Add(time.Hour).Unix(),
	})
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	adminAddr, err := b.ListenAdmin("127.0.0.1:0",
		embed.WithAdminAuthVerifier(auth.NewEd25519Verifier(pub)))
	if err != nil {
		t.Fatalf("ListenAdmin: %v", err)
	}
	res := startStream(t,
		"http://"+adminAddr+"/api/v1/events?account=acme", string(token), 1)

	// Act
	if err := b.CreateTopic(embed.TopicSpec{Name: "other.secret", PartitionCount: 1, Account: "other"}); err != nil {
		t.Fatalf("CreateTopic other: %v", err)
	}
	if err := b.CreateTopic(embed.TopicSpec{Name: "acme.orders", PartitionCount: 1, Account: "acme"}); err != nil {
		t.Fatalf("CreateTopic acme: %v", err)
	}

	// Assert
	evs := await(t, res)
	if got := topicsOf(evs)[0]; got != "acme.orders" {
		t.Errorf("first topic = %q, want acme.orders", got)
	}
}

func TestEmbed_EventsFilterRejectsBadQueries(t *testing.T) {
	// A typo'd kind would otherwise produce a stream that is silently
	// empty forever, which is indistinguishable from a quiet broker.
	// Failing loudly at subscribe time is the kinder contract.
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}

	tests := []struct {
		name  string
		query string
		want  string
	}{
		{name: "unknown kind", query: "kind=topic.creeated", want: "topic.creeated"},
		{name: "empty kind", query: "kind=", want: "kind"},
		{name: "unknown kind among valid ones", query: "kind=topic.created&kind=nope", want: "nope"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Act
			body, code := getRaw(t, "http://"+metricsAddr+"/events?"+tt.query, "")

			// Assert
			if code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body %s", code, body)
			}
			if !strings.Contains(body, tt.want) {
				t.Errorf("error body %q does not name %q", body, tt.want)
			}
		})
	}
}

func TestEmbed_EventsFilterBoundsTheNumberOfValues(t *testing.T) {
	// Filter values are user-controlled and become map entries, so the
	// count is capped rather than trusted.
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	query := ""
	for i := 0; i <= embed.MaxEventFilterValues; i++ {
		if i > 0 {
			query += "&"
		}
		query += "topic=t" + strconv.Itoa(i)
	}

	// Act
	body, code := getRaw(t, "http://"+metricsAddr+"/events?"+query, "")

	// Assert
	if code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400 for %d filter values; body %s",
			code, embed.MaxEventFilterValues+1, body)
	}
}

func TestEmbed_EventsNoQueryStreamsEverything(t *testing.T) {
	// The unfiltered path must stay unchanged — `holocronctl watch`
	// passes no query at all.
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	res := startStream(t, "http://"+metricsAddr+"/events", "", 2)

	// Act
	for _, name := range []string{"one", "two"} {
		if err := b.CreateTopic(embed.TopicSpec{Name: name, PartitionCount: 1}); err != nil {
			t.Fatalf("CreateTopic %s: %v", name, err)
		}
	}

	// Assert
	evs := await(t, res)
	if got := topicsOf(evs); len(got) != 2 || got[0] != "one" || got[1] != "two" {
		t.Errorf("topics = %v, want [one two]", got)
	}
}
