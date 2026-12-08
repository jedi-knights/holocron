package embed_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/proto"
)

// The inspection API's /events stream is account-scoped: a tenant sees
// only its own account's events. The unauthenticated stream on the
// metrics port stays unfiltered on purpose — that port has no
// authentication boundary at all and already exposes per-topic data
// through /metrics' consumer-lag gauge, so there is no account to scope
// to and filtering would only break `holocronctl watch`.

// sseEvent is one decoded SSE frame.
type sseEvent struct {
	name string
	data map[string]any
}

// sseResult carries a stream read back to the test goroutine.
//
// The reader deliberately takes no *testing.T: it runs on its own
// goroutine, and t.Fatalf outside the test goroutine is a testing-package
// violation that go vet flags. Errors travel back as values and the test
// goroutine decides how to fail.
type sseResult struct {
	events []sseEvent
	err    error
}

// readSSEStream opens url, closes ready once the server's opening
// comment proves the subscription is registered, and then collects
// frames until it has want of them or ctx expires.
//
// The ready signal replaces a sleep: the handler writes its banner
// after Subscribe returns, so a publisher that waits for it cannot
// race ahead of the subscription.
func readSSEStream(ctx context.Context, url, token string, want int, ready chan<- struct{}) sseResult {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return sseResult{err: err}
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return sseResult{err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return sseResult{err: fmt.Errorf("GET %s: status %d", url, resp.StatusCode)}
	}

	var (
		out     []sseEvent
		pending sseEvent
		opened  bool
	)
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, ":"):
			// Opening banner or keepalive — the subscription is live.
			if !opened {
				opened = true
				close(ready)
			}
		case strings.HasPrefix(line, "event: "):
			pending.name = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			payload := strings.TrimPrefix(line, "data: ")
			pending.data = map[string]any{}
			if err := json.Unmarshal([]byte(payload), &pending.data); err != nil {
				return sseResult{events: out, err: fmt.Errorf("decode %q: %w", payload, err)}
			}
			out = append(out, pending)
			pending = sseEvent{}
			if len(out) >= want {
				return sseResult{events: out}
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return sseResult{events: out, err: err}
	}
	return sseResult{events: out, err: fmt.Errorf("stream ended with %d/%d events", len(out), want)}
}

// startStream subscribes in the background and blocks until the
// subscription is confirmed live, returning a channel for the result.
func startStream(t *testing.T, url, token string, want int) <-chan sseResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	ready := make(chan struct{})
	res := make(chan sseResult, 1)
	go func() { res <- readSSEStream(ctx, url, token, want, ready) }()
	select {
	case <-ready:
	case r := <-res:
		t.Fatalf("stream failed before opening: %v", r.err)
	case <-time.After(5 * time.Second):
		t.Fatal("stream did not open within 5s")
	}
	return res
}

// await blocks for the stream result and fails the test on error.
func await(t *testing.T, res <-chan sseResult) []sseEvent {
	t.Helper()
	r := <-res
	if r.err != nil {
		t.Fatalf("stream: %v (got %d events)", r.err, len(r.events))
	}
	return r.events
}

// topicsOf extracts the topic field of each frame.
func topicsOf(evs []sseEvent) []string {
	out := make([]string, 0, len(evs))
	for _, ev := range evs {
		topic, _ := ev.data["topic"].(string)
		out = append(out, topic)
	}
	return out
}

func TestEmbed_ActivityEventsCarryTheOwningAccount(t *testing.T) {
	// Without an account on the event there is nothing to filter on, so
	// this is the prerequisite for an account-scoped stream. Event.Account
	// is documented as "the owning tenant account", but topic.activity
	// never populated it.
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	if err := b.CreateTopic(embed.TopicSpec{Name: "acme.orders", PartitionCount: 1, Account: "acme"}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	res := startStream(t, "http://"+metricsAddr+"/events", "", 1)

	// Act
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := b.Transport().Publish(ctx,
		proto.PartitionRef{Topic: "acme.orders", Index: 0},
		proto.Record{Value: []byte("x")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	b.FlushActivity()

	// Assert
	evs := await(t, res)
	if evs[0].name != "topic.activity" {
		t.Fatalf("first event = %q, want topic.activity", evs[0].name)
	}
	if got := evs[0].data["account"]; got != "acme" {
		t.Errorf("topic.activity account = %v, want acme", got)
	}
}

func TestEmbed_AdminEventsFiltersByAccount(t *testing.T) {
	// Arrange — the admin API authenticated as an acme tenant.
	pub, priv := mustEd25519Keypair(t)
	token := mustIssueJWT(t, priv, auth.Claims{
		Subject: "acme-ops",
		Account: "acme",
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
	res := startStream(t, "http://"+adminAddr+"/api/v1/events", string(token), 1)

	// Act — another account's topic first, so a missing filter shows up
	// as the wrong first frame rather than as a merely-extra frame.
	if err := b.CreateTopic(embed.TopicSpec{Name: "other.secret", PartitionCount: 1, Account: "other"}); err != nil {
		t.Fatalf("CreateTopic other: %v", err)
	}
	if err := b.CreateTopic(embed.TopicSpec{Name: "acme.orders", PartitionCount: 1, Account: "acme"}); err != nil {
		t.Fatalf("CreateTopic acme: %v", err)
	}

	// Assert
	evs := await(t, res)
	got := topicsOf(evs)
	for _, topic := range got {
		if topic == "other.secret" {
			t.Errorf("tenant saw another account's event; topics = %v", got)
		}
	}
	if got[0] != "acme.orders" {
		t.Errorf("first topic = %q, want acme.orders", got[0])
	}
}

func TestEmbed_AdminEventsOperatorSeesEveryAccount(t *testing.T) {
	// The operator (no account claim) must keep seeing everything, or
	// account scoping breaks the ops dashboard it exists for.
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
	res := startStream(t, "http://"+adminAddr+"/api/v1/events", string(token), 1)

	// Act
	if err := b.CreateTopic(embed.TopicSpec{Name: "other.secret", PartitionCount: 1, Account: "other"}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	// Assert
	evs := await(t, res)
	if got := topicsOf(evs); got[0] != "other.secret" {
		t.Errorf("operator first topic = %q, want other.secret", got[0])
	}
}

func TestEmbed_AdminEventsRequiresAuthLikeEveryOtherRoute(t *testing.T) {
	// Arrange
	pub, _ := mustEd25519Keypair(t)
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	adminAddr, err := b.ListenAdmin("127.0.0.1:0",
		embed.WithAdminAuthVerifier(auth.NewEd25519Verifier(pub)))
	if err != nil {
		t.Fatalf("ListenAdmin: %v", err)
	}

	// Act
	body, code := getRaw(t, "http://"+adminAddr+"/api/v1/events", "")

	// Assert
	if code != http.StatusUnauthorized {
		t.Errorf("status = %d, want 401; body %s", code, body)
	}
}

func TestEmbed_AdminEventsAdvertisedAsACapability(t *testing.T) {
	// Arrange
	_, base := startAdminBroker(t, "events", 1)

	// Act
	var health struct {
		Capabilities []string `json:"capabilities"`
	}
	getJSON(t, base+"/api/v1/health", &health)

	// Assert
	var found bool
	for _, c := range health.Capabilities {
		if c == "events" {
			found = true
		}
	}
	if !found {
		t.Errorf("capabilities %v does not advertise events", health.Capabilities)
	}
}

func TestEmbed_AdminEventsSetsStreamingHeadersNotJSON(t *testing.T) {
	// The shared security middleware sets Content-Type: application/json
	// on every route; the SSE handler must override it or no client will
	// parse the stream. The hardening header must survive the override.
	// Arrange
	_, base := startAdminBroker(t, "events", 1)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/v1/events", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}

	// Act
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	// Assert
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("Content-Type = %q, want text/event-stream", ct)
	}
	if cc := resp.Header.Get("Cache-Control"); cc != "no-cache" {
		t.Errorf("Cache-Control = %q, want no-cache (not the no-store default)", cc)
	}
	if resp.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Error("X-Content-Type-Options: nosniff was lost in the override")
	}
}

func TestEmbed_MetricsEventsStreamStaysUnfiltered(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	res := startStream(t, "http://"+metricsAddr+"/events", "", 1)

	// Act
	if err := b.CreateTopic(embed.TopicSpec{Name: "tenant.private", PartitionCount: 1, Account: "tenant"}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	// Assert
	evs := await(t, res)
	if got := topicsOf(evs); got[0] != "tenant.private" {
		t.Errorf("metrics stream topic = %q, want tenant.private (unfiltered)", got[0])
	}
}

func TestEmbed_EveryLifecycleEventKindCarriesTheAccount(t *testing.T) {
	// Only topic.created ever populated Account. An account filter over
	// events that do not carry one silently drops them for every tenant,
	// so each kind is pinned individually rather than trusting that
	// "lifecycle events have an account".
	//
	// topic.deleted is the fragile one: the registry entry is gone after
	// the delete, so the account has to be read first. Reordering those
	// two statements is an easy and completely silent regression.
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	res := startStream(t, "http://"+metricsAddr+"/events", "", 3)

	// Act — create, update, delete the same tenant-owned topic.
	if err := b.CreateTopic(embed.TopicSpec{Name: "acme.orders", PartitionCount: 1, Account: "acme"}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if err := b.UpdateTopicConfig("acme.orders", 60000, 4096); err != nil {
		t.Fatalf("UpdateTopicConfig: %v", err)
	}
	if err := b.DeleteTopic("acme.orders"); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}

	// Assert
	evs := await(t, res)
	want := []string{"topic.created", "topic.updated", "topic.deleted"}
	if len(evs) != len(want) {
		t.Fatalf("got %d events, want %d: %+v", len(evs), len(want), evs)
	}
	for i, kind := range want {
		if evs[i].name != kind {
			t.Errorf("event %d = %q, want %q", i, evs[i].name, kind)
			continue
		}
		if got := evs[i].data["account"]; got != "acme" {
			t.Errorf("%s account = %v, want acme", kind, got)
		}
	}
}

func TestEmbed_AdminEventsDeliversEveryKindToTheOwningTenant(t *testing.T) {
	// The end-to-end consequence of the fix above: a tenant subscribed
	// to the account-scoped stream must receive all three lifecycle
	// kinds for its own topic. Before the fix it would have seen only
	// topic.created, because the other two carried no account and
	// AccountVisible("acme", "") is false.
	// Arrange
	pub, priv := mustEd25519Keypair(t)
	token := mustIssueJWT(t, priv, auth.Claims{
		Subject: "acme-ops",
		Account: "acme",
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
	res := startStream(t, "http://"+adminAddr+"/api/v1/events", string(token), 3)

	// Act
	if err := b.CreateTopic(embed.TopicSpec{Name: "acme.orders", PartitionCount: 1, Account: "acme"}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if err := b.UpdateTopicConfig("acme.orders", 60000, 4096); err != nil {
		t.Fatalf("UpdateTopicConfig: %v", err)
	}
	if err := b.DeleteTopic("acme.orders"); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}

	// Assert
	evs := await(t, res)
	for i, kind := range []string{"topic.created", "topic.updated", "topic.deleted"} {
		if evs[i].name != kind {
			t.Errorf("event %d = %q, want %q", i, evs[i].name, kind)
		}
	}
}
