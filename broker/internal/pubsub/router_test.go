package pubsub_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jedi-knights/holocron/broker/internal/pubsub"
)

// TestRouter_ExactMatch is the simplest acceptance: a subscriber on
// a concrete filter receives messages published to that exact topic.
func TestRouter_ExactMatch(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	var got [][]byte
	var mu sync.Mutex
	_, err := r.Subscribe("a/b/c", func(topic string, payload []byte, _ pubsub.PublishMeta) {
		mu.Lock()
		got = append(got, append([]byte(nil), payload...))
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Act
	n, err := r.Publish("a/b/c", []byte("hello"))
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Assert
	if n != 1 {
		t.Errorf("Publish count: got %d, want 1", n)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || string(got[0]) != "hello" {
		t.Errorf("handler payloads: got %q, want [hello]", got)
	}
}

// TestRouter_PlusSingleLevelWildcard — property 11 from
// docs/multimodel/testing-strategy.md.
func TestRouter_PlusSingleLevelWildcard(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	var count atomic.Int32
	_, err := r.Subscribe("a/+/c", func(string, []byte, pubsub.PublishMeta) { count.Add(1) })
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Act + Assert — 3 matches, 2 non-matches.
	cases := []struct {
		topic string
		match bool
	}{
		{"a/x/c", true},
		{"a/y/c", true},
		{"a/longer-level/c", true},
		{"a/b/d", false},
		{"a/b", false},
		{"a/b/c/d", false},
	}
	for _, c := range cases {
		before := count.Load()
		if _, err := r.Publish(c.topic, nil); err != nil {
			t.Fatalf("Publish %q: %v", c.topic, err)
		}
		after := count.Load()
		matched := after > before
		if matched != c.match {
			t.Errorf("topic %q: matched=%v, want %v", c.topic, matched, c.match)
		}
	}
}

// TestRouter_HashMultiLevelWildcard proves '#' matches zero-or-more
// levels at or below the filter's position — the multi-level trailing
// wildcard specified by MQTT 5.0 Section 4.7.
func TestRouter_HashMultiLevelWildcard(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	var count atomic.Int32
	_, err := r.Subscribe("a/#", func(string, []byte, pubsub.PublishMeta) { count.Add(1) })
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Act — three publishes that should all match plus one that
	// should not (differing root level).
	topics := []string{"a/b", "a/b/c", "a/b/c/d/e/f/g"}
	for _, topic := range topics {
		if _, err := r.Publish(topic, nil); err != nil {
			t.Fatalf("Publish %q: %v", topic, err)
		}
	}

	// Assert — all three match.
	if got, want := count.Load(), int32(3); got != want {
		t.Errorf("match count: got %d, want %d", got, want)
	}

	// Act — a non-matching publish should not change the count.
	before := count.Load()
	if _, err := r.Publish("x/y", nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if got := count.Load(); got != before {
		t.Errorf("non-match publish incremented count: before=%d, after=%d", before, got)
	}
}

// TestRouter_HashMatchesZeroLevels covers the edge case: filter "a/#"
// MUST match publish "a" (the zero-level case). MQTT 5.0 §4.7.1.
func TestRouter_HashMatchesZeroLevels(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	var count atomic.Int32
	_, err := r.Subscribe("a/#", func(string, []byte, pubsub.PublishMeta) { count.Add(1) })
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Act
	if _, err := r.Publish("a", nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Assert
	if got, want := count.Load(), int32(1); got != want {
		t.Errorf("zero-level match: got %d, want %d", got, want)
	}
}

// TestRouter_HashOnlyMatchesEverything — the universal filter.
func TestRouter_HashOnlyMatchesEverything(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	var count atomic.Int32
	_, err := r.Subscribe("#", func(string, []byte, pubsub.PublishMeta) { count.Add(1) })
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Act — every topic should match '#'.
	for _, topic := range []string{"a", "a/b", "a/b/c", "x/y/z"} {
		if _, err := r.Publish(topic, nil); err != nil {
			t.Fatalf("Publish %q: %v", topic, err)
		}
	}

	// Assert
	if got, want := count.Load(), int32(4); got != want {
		t.Errorf("universal match: got %d, want %d", got, want)
	}
}

// TestRouter_DollarTopicsExcludedFromRootWildcard — MQTT 5.0 §4.7.2:
// '$'-prefixed topics are not matched by '+' or '#' at the root.
func TestRouter_DollarTopicsExcludedFromRootWildcard(t *testing.T) {
	// Arrange — a universal '#' subscriber plus a specific '$SYS'
	// subscriber.
	r := pubsub.NewRouter()
	var hashHits, dollarHits atomic.Int32
	if _, err := r.Subscribe("#", func(string, []byte, pubsub.PublishMeta) { hashHits.Add(1) }); err != nil {
		t.Fatalf("Subscribe #: %v", err)
	}
	if _, err := r.Subscribe("$SYS/count", func(string, []byte, pubsub.PublishMeta) { dollarHits.Add(1) }); err != nil {
		t.Fatalf("Subscribe $SYS: %v", err)
	}

	// Act — a dollar-prefixed publish must reach only the specific
	// subscriber, not the universal one.
	if _, err := r.Publish("$SYS/count", nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Assert
	if got := hashHits.Load(); got != 0 {
		t.Errorf("# matched $-topic: hashHits=%d, want 0", got)
	}
	if got := dollarHits.Load(); got != 1 {
		t.Errorf("$SYS specific subscriber: dollarHits=%d, want 1", got)
	}
}

// TestRouter_MultipleSubscribersEachGetMessage — property 10
// (fan-out) from testing-strategy.md.
func TestRouter_MultipleSubscribersEachGetMessage(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	const n = 50
	var hits atomic.Int32
	for i := 0; i < n; i++ {
		if _, err := r.Subscribe("fan/out", func(string, []byte, pubsub.PublishMeta) { hits.Add(1) }); err != nil {
			t.Fatalf("Subscribe %d: %v", i, err)
		}
	}

	// Act
	delivered, err := r.Publish("fan/out", []byte("x"))
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Assert
	if delivered != n {
		t.Errorf("delivered: got %d, want %d", delivered, n)
	}
	if got := hits.Load(); got != int32(n) {
		t.Errorf("hits: got %d, want %d", got, n)
	}
}

// TestRouter_Unsubscribe_RemovesHandler verifies the handle lifecycle.
func TestRouter_Unsubscribe_RemovesHandler(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	var hits atomic.Int32
	sub, err := r.Subscribe("t", func(string, []byte, pubsub.PublishMeta) { hits.Add(1) })
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if _, err := r.Publish("t", nil); err != nil {
		t.Fatal(err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("pre-unsubscribe: got %d, want 1", got)
	}

	// Act
	if err := r.Unsubscribe(sub); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	if _, err := r.Publish("t", nil); err != nil {
		t.Fatal(err)
	}

	// Assert
	if got := hits.Load(); got != 1 {
		t.Errorf("post-unsubscribe: got %d, want 1 (no additional hit)", got)
	}
}

// TestRouter_Unsubscribe_UnknownReturnsError covers idempotent-unsub
// callers that treat ErrUnknownSubscription as success.
func TestRouter_Unsubscribe_UnknownReturnsError(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	sub, err := r.Subscribe("t", func(string, []byte, pubsub.PublishMeta) {})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if err := r.Unsubscribe(sub); err != nil {
		t.Fatalf("first Unsubscribe: %v", err)
	}

	// Act — second unsub.
	err = r.Unsubscribe(sub)

	// Assert
	if !errors.Is(err, pubsub.ErrUnknownSubscription) {
		t.Errorf("got %v, want wrapping ErrUnknownSubscription", err)
	}
}

// TestRouter_InvalidFilter_Rejected covers the three malformed
// filter paths from validateFilter.
func TestRouter_InvalidFilter_Rejected(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()

	// Act + Assert
	for _, bad := range []string{
		"",          // empty
		"a/#/b",     // # not final
		"a+/b",      // + mixed with chars
		"a/b/#more", // # mixed with chars
	} {
		_, err := r.Subscribe(bad, func(string, []byte, pubsub.PublishMeta) {})
		if !errors.Is(err, pubsub.ErrInvalidFilter) {
			t.Errorf("Subscribe %q: got %v, want wrapping ErrInvalidFilter", bad, err)
		}
	}
}

// TestRouter_PublishInvalidTopic_Rejected enforces wildcard-free
// publish topics.
func TestRouter_PublishInvalidTopic_Rejected(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()

	// Act + Assert
	for _, bad := range []string{"", "a/+/b", "a/#"} {
		_, err := r.Publish(bad, nil)
		if !errors.Is(err, pubsub.ErrInvalidTopic) {
			t.Errorf("Publish %q: got %v, want wrapping ErrInvalidTopic", bad, err)
		}
	}
}

// TestRouter_Concurrent_PublishSubscribe covers the thread-safety
// claim: concurrent subscribe + publish from many goroutines must
// not race under -race and must not lose deliveries for
// subscribers that were registered before their respective publishes.
func TestRouter_Concurrent_PublishSubscribe(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	const (
		subCount      = 50
		publishesEach = 100
	)
	var hits atomic.Int64
	var subs []*pubsub.Subscription
	for i := 0; i < subCount; i++ {
		s, err := r.Subscribe("race/topic", func(string, []byte, pubsub.PublishMeta) { hits.Add(1) })
		if err != nil {
			t.Fatalf("Subscribe %d: %v", i, err)
		}
		subs = append(subs, s)
	}

	// Act — fan out publishers, each publishing publishesEach times.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < publishesEach; j++ {
				if _, err := r.Publish("race/topic", nil); err != nil {
					t.Errorf("Publish: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	// Assert — every subscriber saw every publish.
	wantHits := int64(8 * publishesEach * subCount)
	if got := hits.Load(); got != wantHits {
		t.Errorf("hits: got %d, want %d", got, wantHits)
	}

	// Act — unsubscribe all, confirm Size() is zero.
	for _, s := range subs {
		if err := r.Unsubscribe(s); err != nil {
			t.Fatalf("Unsubscribe: %v", err)
		}
	}
	if got := r.Size(); got != 0 {
		t.Errorf("Size after full unsubscribe: got %d, want 0", got)
	}
}

// TestRouter_Size_TracksSubscribers is a direct check on the
// observability helper used by the slice-6 holocronctl pubsub tree.
func TestRouter_Size_TracksSubscribers(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	if got := r.Size(); got != 0 {
		t.Fatalf("Size empty: got %d, want 0", got)
	}

	// Act
	s1, _ := r.Subscribe("a/b", func(string, []byte, pubsub.PublishMeta) {})
	s2, _ := r.Subscribe("a/+", func(string, []byte, pubsub.PublishMeta) {})
	_, _ = r.Subscribe("a/#", func(string, []byte, pubsub.PublishMeta) {})

	// Assert
	if got := r.Size(); got != 3 {
		t.Errorf("Size: got %d, want 3", got)
	}
	_ = r.Unsubscribe(s1)
	if got := r.Size(); got != 2 {
		t.Errorf("Size post-1-unsub: got %d, want 2", got)
	}
	_ = r.Unsubscribe(s2)
	if got := r.Size(); got != 1 {
		t.Errorf("Size post-2-unsub: got %d, want 1", got)
	}
}

// TestRouter_PublishRetained_DeliveredToLateSubscriber is the slice-2
// acceptance: a retained publish before any subscriber exists gets
// delivered to the first subscriber that matches.
func TestRouter_PublishRetained_DeliveredToLateSubscriber(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	if _, err := r.PublishRetained("status/online", []byte("1")); err != nil {
		t.Fatalf("PublishRetained: %v", err)
	}
	var received [][]byte
	var mu sync.Mutex

	// Act — subscribe after the retained publish.
	_, err := r.Subscribe("status/+", func(topic string, payload []byte, _ pubsub.PublishMeta) {
		mu.Lock()
		received = append(received, append([]byte(nil), payload...))
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Assert — retained message was delivered synchronously.
	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 || string(received[0]) != "1" {
		t.Errorf("received: got %q, want [1]", received)
	}
}

// TestRouter_PublishRetained_OverwritesPrior proves the "one retained
// per topic" contract. Only the latest retained value is replayed.
func TestRouter_PublishRetained_OverwritesPrior(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	if _, err := r.PublishRetained("t", []byte("first")); err != nil {
		t.Fatal(err)
	}
	if _, err := r.PublishRetained("t", []byte("second")); err != nil {
		t.Fatal(err)
	}
	if _, err := r.PublishRetained("t", []byte("third")); err != nil {
		t.Fatal(err)
	}

	// Act
	var got [][]byte
	var mu sync.Mutex
	_, err := r.Subscribe("t", func(_ string, payload []byte, _ pubsub.PublishMeta) {
		mu.Lock()
		got = append(got, append([]byte(nil), payload...))
		mu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}

	// Assert — exactly the latest value.
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("retained count: got %d, want 1", len(got))
	}
	if string(got[0]) != "third" {
		t.Errorf("retained value: got %q, want %q", got[0], "third")
	}
}

// TestRouter_PublishRetained_EmptyPayloadClears exercises the MQTT
// convention: a retain=true publish with empty payload deletes the
// retained message.
func TestRouter_PublishRetained_EmptyPayloadClears(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	if _, err := r.PublishRetained("t", []byte("x")); err != nil {
		t.Fatal(err)
	}
	// Clear.
	if _, err := r.PublishRetained("t", nil); err != nil {
		t.Fatal(err)
	}

	// Act
	var count atomic.Int32
	_, err := r.Subscribe("t", func(string, []byte, pubsub.PublishMeta) { count.Add(1) })
	if err != nil {
		t.Fatal(err)
	}

	// Assert — subscriber received nothing (cleared retained).
	if got := count.Load(); got != 0 {
		t.Errorf("hits after clear: got %d, want 0", got)
	}
}

// TestRouter_PublishRetained_FanoutAlsoFires verifies that retained
// publishes STILL deliver to existing subscribers — retain is an
// additive property on top of the normal fan-out.
func TestRouter_PublishRetained_FanoutAlsoFires(t *testing.T) {
	// Arrange — subscribe first, then publish with retain.
	r := pubsub.NewRouter()
	var count atomic.Int32
	_, err := r.Subscribe("t", func(string, []byte, pubsub.PublishMeta) { count.Add(1) })
	if err != nil {
		t.Fatal(err)
	}

	// Act
	delivered, err := r.PublishRetained("t", []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}

	// Assert — retained publish still fanned out to the live subscriber.
	if delivered != 1 {
		t.Errorf("delivered: got %d, want 1", delivered)
	}
	if got := count.Load(); got != 1 {
		t.Errorf("hits: got %d, want 1", got)
	}
}

// TestRouter_PublishRetained_WildcardMatch confirms the replay path
// handles wildcard filters, not just exact-match.
func TestRouter_PublishRetained_WildcardMatch(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	for _, topic := range []string{"sensors/a/temp", "sensors/b/temp", "sensors/a/humidity"} {
		if _, err := r.PublishRetained(topic, []byte(topic)); err != nil {
			t.Fatalf("PublishRetained %q: %v", topic, err)
		}
	}
	var got []string
	var mu sync.Mutex

	// Act
	_, err := r.Subscribe("sensors/+/temp", func(topic string, _ []byte, _ pubsub.PublishMeta) {
		mu.Lock()
		got = append(got, topic)
		mu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}

	// Assert — the two temp topics, not the humidity one. Order is
	// not guaranteed by retained replay; check as a set.
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("retained matches: got %d, want 2 (%v)", len(got), got)
	}
	seen := make(map[string]bool, 2)
	for _, topic := range got {
		seen[topic] = true
	}
	if !seen["sensors/a/temp"] || !seen["sensors/b/temp"] {
		t.Errorf("retained topics: got %v, want [sensors/a/temp sensors/b/temp]", got)
	}
}

// TestRouter_PublishRetained_DollarTopicsExcludedFromWildcard mirrors
// the §4.7.2 rule for retained replay: a retained '$SYS/ping' does
// NOT get replayed to a '#' subscriber.
func TestRouter_PublishRetained_DollarTopicsExcludedFromWildcard(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	if _, err := r.PublishRetained("$SYS/ping", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if _, err := r.PublishRetained("public/ping", []byte("2")); err != nil {
		t.Fatal(err)
	}
	var got []string
	var mu sync.Mutex

	// Act — universal '#' subscriber.
	_, err := r.Subscribe("#", func(topic string, _ []byte, _ pubsub.PublishMeta) {
		mu.Lock()
		got = append(got, topic)
		mu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}

	// Assert — only the public topic.
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || got[0] != "public/ping" {
		t.Errorf("retained to # subscriber: got %v, want [public/ping]", got)
	}
}

// TestRouter_SharedSubscription_RoundRobin is the slice-7 acceptance
// for MQTT 5.0 Section 4.8.2's shared-subscription semantics: two
// subscribers in the same group load-balance incoming messages, with
// each message landing on exactly one of them (round-robin).
func TestRouter_SharedSubscription_RoundRobin(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	var aCount, bCount int32
	_, err := r.Subscribe("$share/g1/orders/#", func(topic string, payload []byte, _ pubsub.PublishMeta) {
		atomic.AddInt32(&aCount, 1)
	})
	if err != nil {
		t.Fatalf("Subscribe A: %v", err)
	}
	_, err = r.Subscribe("$share/g1/orders/#", func(topic string, payload []byte, _ pubsub.PublishMeta) {
		atomic.AddInt32(&bCount, 1)
	})
	if err != nil {
		t.Fatalf("Subscribe B: %v", err)
	}

	// Act — publish 4 messages.
	for i := 0; i < 4; i++ {
		if _, err := r.Publish("orders/new", []byte{byte(i)}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}

	// Assert — each subscriber received exactly 2 (round-robin).
	a := atomic.LoadInt32(&aCount)
	b := atomic.LoadInt32(&bCount)
	if a+b != 4 {
		t.Errorf("total deliveries: got %d, want 4 (shared delivery to one per message)", a+b)
	}
	if a != 2 || b != 2 {
		t.Errorf("round-robin split: got (A=%d, B=%d), want (2, 2)", a, b)
	}
}

// TestRouter_SharedSubscription_SeparateGroupsEachReceive confirms
// cross-group fan-out: two distinct shared groups each receive every
// matching publish (one message per group).
func TestRouter_SharedSubscription_SeparateGroupsEachReceive(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	var g1, g2 int32
	_, _ = r.Subscribe("$share/g1/t", func(string, []byte, pubsub.PublishMeta) { atomic.AddInt32(&g1, 1) })
	_, _ = r.Subscribe("$share/g2/t", func(string, []byte, pubsub.PublishMeta) { atomic.AddInt32(&g2, 1) })

	// Act
	_, _ = r.Publish("t", []byte("x"))
	_, _ = r.Publish("t", []byte("y"))

	// Assert — each group received both messages.
	if got := atomic.LoadInt32(&g1); got != 2 {
		t.Errorf("g1: got %d, want 2", got)
	}
	if got := atomic.LoadInt32(&g2); got != 2 {
		t.Errorf("g2: got %d, want 2", got)
	}
}

// TestRouter_SharedAndRegular_CoexistOnSameTopic proves shared and
// regular subscriptions are additive — a regular subscriber on
// "orders/#" plus a shared subscriber on "$share/g/orders/#" both
// receive every matching publish exactly once.
func TestRouter_SharedAndRegular_CoexistOnSameTopic(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	var reg, sh int32
	_, _ = r.Subscribe("orders/#", func(string, []byte, pubsub.PublishMeta) { atomic.AddInt32(&reg, 1) })
	_, _ = r.Subscribe("$share/g/orders/#", func(string, []byte, pubsub.PublishMeta) { atomic.AddInt32(&sh, 1) })

	// Act
	_, _ = r.Publish("orders/42", []byte("x"))
	_, _ = r.Publish("orders/43", []byte("y"))

	// Assert
	if got := atomic.LoadInt32(&reg); got != 2 {
		t.Errorf("regular subscriber: got %d, want 2", got)
	}
	if got := atomic.LoadInt32(&sh); got != 2 {
		t.Errorf("shared subscriber: got %d, want 2 (sole group member)", got)
	}
}

// TestRouter_SharedSubscription_Unsubscribe_StopsDelivery verifies
// Unsubscribe from a shared group removes just that subscriber —
// remaining group members continue to receive the full round-robin.
func TestRouter_SharedSubscription_Unsubscribe_StopsDelivery(t *testing.T) {
	// Arrange
	r := pubsub.NewRouter()
	var aCount, bCount int32
	subA, _ := r.Subscribe("$share/g/x", func(string, []byte, pubsub.PublishMeta) { atomic.AddInt32(&aCount, 1) })
	_, _ = r.Subscribe("$share/g/x", func(string, []byte, pubsub.PublishMeta) { atomic.AddInt32(&bCount, 1) })

	// Act — unsubscribe A, then publish twice.
	if err := r.Unsubscribe(subA); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	_, _ = r.Publish("x", []byte("1"))
	_, _ = r.Publish("x", []byte("2"))

	// Assert — B took both; A got none.
	if got := atomic.LoadInt32(&aCount); got != 0 {
		t.Errorf("A after Unsubscribe: got %d, want 0", got)
	}
	if got := atomic.LoadInt32(&bCount); got != 2 {
		t.Errorf("B after A Unsubscribe: got %d, want 2", got)
	}
}

// TestRouter_SharedSubscription_MalformedFilter_Rejected confirms
// the parser's edge cases: "$share/" with no group, missing filter,
// or a wildcard in the group name all surface ErrInvalidFilter.
func TestRouter_SharedSubscription_MalformedFilter_Rejected(t *testing.T) {
	r := pubsub.NewRouter()
	cases := []string{
		"$share//filter",  // empty group
		"$share/group",    // no filter suffix
		"$share/group/",   // empty filter suffix
		"$share/+/filter", // wildcard in group
		"$share/#/filter", // wildcard in group
	}
	for _, f := range cases {
		if _, err := r.Subscribe(f, func(string, []byte, pubsub.PublishMeta) {}); err == nil {
			t.Errorf("Subscribe(%q): got nil, want error", f)
		}
	}
}

// TestRouter_RetainedCount exercises the accessor used by the
// $SYS/broker/retained/count observability metric: a fresh router
// reports 0; each PublishRetained with a non-empty payload bumps
// the count; a PublishRetained with an empty payload (the "clear
// retained" convention) brings it back down.
func TestRouter_RetainedCount(t *testing.T) {
	r := pubsub.NewRouter()

	// Arrange + Act — empty router starts at 0.
	// Assert
	if got := r.RetainedCount(); got != 0 {
		t.Errorf("empty router: got %d, want 0", got)
	}

	// Act — two retained topics → count = 2.
	if _, err := r.PublishRetained("workload/a", []byte("1")); err != nil {
		t.Fatalf("PublishRetained a: %v", err)
	}
	if _, err := r.PublishRetained("workload/b", []byte("2")); err != nil {
		t.Fatalf("PublishRetained b: %v", err)
	}
	// Assert
	if got := r.RetainedCount(); got != 2 {
		t.Errorf("after two publishes: got %d, want 2", got)
	}

	// Act — clear workload/a with an empty payload.
	if _, err := r.PublishRetained("workload/a", nil); err != nil {
		t.Fatalf("PublishRetained clear: %v", err)
	}
	// Assert
	if got := r.RetainedCount(); got != 1 {
		t.Errorf("after clear: got %d, want 1", got)
	}
}
