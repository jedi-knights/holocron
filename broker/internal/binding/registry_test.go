package binding_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jedi-knights/holocron/broker/internal/binding"
	"github.com/jedi-knights/holocron/broker/internal/pubsub"
	"github.com/jedi-knights/holocron/broker/internal/queue"
	"github.com/jedi-knights/holocron/proto"
)

// newFixture builds a router + queue manager + registry triple with
// the named queues already created.
func newFixture(t *testing.T, queues ...string) (*pubsub.Router, *queue.Manager, *binding.Registry) {
	t.Helper()
	r := pubsub.NewRouter()
	m := queue.NewManager()
	t.Cleanup(func() { _ = m.Close() })
	for _, q := range queues {
		if err := m.CreateQueue(q); err != nil {
			t.Fatalf("CreateQueue(%q): %v", q, err)
		}
	}
	return r, m, binding.NewRegistry(r, m)
}

// drain consumes every pending message from a queue and returns the
// values in delivery order.
func drain(t *testing.T, m *queue.Manager, q string) []string {
	t.Helper()
	ctx := context.Background()
	var got []string
	// Bounded: a test never publishes more than this many records.
	const maxDrain = 100
	for range maxDrain {
		d, err := m.Consume(ctx, q, "drain")
		if err != nil {
			t.Fatalf("Consume(%q): %v", q, err)
		}
		if d == nil {
			break
		}
		got = append(got, string(d.Record.Value))
		if err := m.Ack(ctx, d.ID); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
	return got
}

// TestRegistry_FanOutToMultipleQueues is the headline capability: one
// publish reaches every durable queue whose binding matches — the
// SNS-to-SQS fan-out shape. Each queue gets its OWN copy, so each can
// ack, retry, and dead-letter independently.
func TestRegistry_FanOutToMultipleQueues(t *testing.T) {
	// Arrange
	r, m, reg := newFixture(t, "billing", "shipping", "analytics")
	for _, q := range []string{"billing", "shipping", "analytics"} {
		if err := reg.Bind(q, "orders/created", binding.Direct); err != nil {
			t.Fatalf("Bind(%q): %v", q, err)
		}
	}

	// Act — one publish.
	if _, err := r.Publish("orders/created", []byte("order-42")); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Assert — all three queues received their own copy.
	for _, q := range []string{"billing", "shipping", "analytics"} {
		got := drain(t, m, q)
		if len(got) != 1 || got[0] != "order-42" {
			t.Errorf("queue %q: got %v, want [order-42]", q, got)
		}
	}
}

// TestRegistry_TopicBinding_MatchesWildcard proves a `topic` binding
// interprets MQTT-style wildcards, per ADR-0008.
func TestRegistry_TopicBinding_MatchesWildcard(t *testing.T) {
	// Arrange
	r, m, reg := newFixture(t, "audit")
	if err := reg.Bind("audit", "orders/+", binding.Topic); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	// Act
	for _, topic := range []string{"orders/created", "orders/shipped", "payments/settled"} {
		if _, err := r.Publish(topic, []byte(topic)); err != nil {
			t.Fatalf("Publish(%q): %v", topic, err)
		}
	}

	// Assert — only the two orders/* topics matched.
	got := drain(t, m, "audit")
	want := []string{"orders/created", "orders/shipped"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("index %d: got %q, want %q", i, got[i], want[i])
		}
	}
}

// TestRegistry_DirectBinding_RequiresExactMatch proves `direct` does
// not match a sibling topic — ADR-0008's exact-routing-key semantics.
func TestRegistry_DirectBinding_RequiresExactMatch(t *testing.T) {
	// Arrange
	r, m, reg := newFixture(t, "billing")
	if err := reg.Bind("billing", "orders/created", binding.Direct); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	// Act
	if _, err := r.Publish("orders/shipped", []byte("nope")); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Assert
	if got := drain(t, m, "billing"); len(got) != 0 {
		t.Errorf("direct binding matched a sibling topic: got %v, want none", got)
	}
}

// TestRegistry_DirectBinding_RejectsWildcardPattern keeps the two
// binding kinds honest: a wildcard in a `direct` pattern is a caller
// error, not a pattern that silently matches one literal topic whose
// name contains '+' (which ADR-0004 forbids anyway).
func TestRegistry_DirectBinding_RejectsWildcardPattern(t *testing.T) {
	// Arrange
	_, _, reg := newFixture(t, "billing")

	// Act
	err := reg.Bind("billing", "orders/+", binding.Direct)

	// Assert
	if !errors.Is(err, binding.ErrWildcardInDirectBinding) {
		t.Errorf("got %v, want ErrWildcardInDirectBinding", err)
	}
}

// TestRegistry_Unbind_StopsDelivery proves Unbind actually detaches
// the subscription rather than merely forgetting the bookkeeping.
func TestRegistry_Unbind_StopsDelivery(t *testing.T) {
	// Arrange
	r, m, reg := newFixture(t, "billing")
	if err := reg.Bind("billing", "orders/created", binding.Direct); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if _, err := r.Publish("orders/created", []byte("before")); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act
	if err := reg.Unbind("billing", "orders/created"); err != nil {
		t.Fatalf("Unbind: %v", err)
	}
	if _, err := r.Publish("orders/created", []byte("after")); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Assert — only the pre-unbind message landed.
	got := drain(t, m, "billing")
	if len(got) != 1 || got[0] != "before" {
		t.Errorf("got %v, want [before]", got)
	}
}

// TestRegistry_Bind_UnknownQueue_Rejected prevents a binding that
// would route into a hole. Mirrors the DLQ-must-exist rule in
// CreateQueue.
func TestRegistry_Bind_UnknownQueue_Rejected(t *testing.T) {
	// Arrange
	_, _, reg := newFixture(t)

	// Act
	err := reg.Bind("ghost", "orders/created", binding.Direct)

	// Assert
	if !errors.Is(err, binding.ErrQueueNotFound) {
		t.Errorf("got %v, want ErrQueueNotFound", err)
	}
}

// TestRegistry_Bind_Duplicate_Rejected makes a repeated bind an error
// rather than silently installing a second subscription that would
// double-deliver every matching message.
func TestRegistry_Bind_Duplicate_Rejected(t *testing.T) {
	// Arrange
	r, m, reg := newFixture(t, "billing")
	if err := reg.Bind("billing", "orders/created", binding.Direct); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	// Act
	err := reg.Bind("billing", "orders/created", binding.Direct)

	// Assert
	if !errors.Is(err, binding.ErrBindingExists) {
		t.Fatalf("got %v, want ErrBindingExists", err)
	}
	if _, perr := r.Publish("orders/created", []byte("once")); perr != nil {
		t.Fatalf("Publish: %v", perr)
	}
	if got := drain(t, m, "billing"); len(got) != 1 {
		t.Errorf("duplicate bind double-delivered: got %v, want exactly one copy", got)
	}
}

// TestRegistry_Unbind_Unknown_Rejected surfaces a stale unbind rather
// than silently succeeding, so an operator script sees the mismatch.
func TestRegistry_Unbind_Unknown_Rejected(t *testing.T) {
	// Arrange
	_, _, reg := newFixture(t, "billing")

	// Act
	err := reg.Unbind("billing", "orders/created")

	// Assert
	if !errors.Is(err, binding.ErrBindingNotFound) {
		t.Errorf("got %v, want ErrBindingNotFound", err)
	}
}

// TestRegistry_Bindings_ListsEveryBinding covers the operator
// introspection surface.
func TestRegistry_Bindings_ListsEveryBinding(t *testing.T) {
	// Arrange
	_, _, reg := newFixture(t, "billing", "audit")
	if err := reg.Bind("billing", "orders/created", binding.Direct); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if err := reg.Bind("audit", "orders/#", binding.Topic); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	// Act
	got := reg.Bindings()

	// Assert — sorted by (queue, pattern) for stable operator output.
	if len(got) != 2 {
		t.Fatalf("got %d bindings, want 2: %+v", len(got), got)
	}
	if got[0].Queue != "audit" || got[0].Pattern != "orders/#" || got[0].Kind != binding.Topic {
		t.Errorf("bindings[0]: got %+v, want audit/orders/# topic", got[0])
	}
	if got[1].Queue != "billing" || got[1].Pattern != "orders/created" || got[1].Kind != binding.Direct {
		t.Errorf("bindings[1]: got %+v, want billing/orders/created direct", got[1])
	}
}

// TestRegistry_Bind_DoesNotReplayRetained pins the deliberate choice
// to suppress retained-message replay on bind. A durable queue that
// binds should start receiving NEW matching messages, not instantly
// inherit the retained backlog it never asked for.
func TestRegistry_Bind_DoesNotReplayRetained(t *testing.T) {
	// Arrange
	r, m, reg := newFixture(t, "billing")
	if _, err := r.PublishRetained("orders/created", []byte("retained")); err != nil {
		t.Fatalf("PublishRetained: %v", err)
	}

	// Act
	if err := reg.Bind("billing", "orders/created", binding.Direct); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	// Assert
	if got := drain(t, m, "billing"); len(got) != 0 {
		t.Errorf("bind replayed the retained backlog: got %v, want none", got)
	}
}

// TestRegistry_FanOut_QueuesRetainIndependentDelivery proves the
// copies are genuinely independent: nacking in one queue does not
// disturb another's delivery state. This is what makes per-queue
// retry + DLQ work, i.e. SNS's per-subscription redrive policy.
func TestRegistry_FanOut_QueuesRetainIndependentDelivery(t *testing.T) {
	// Arrange
	ctx := context.Background()
	r, m, reg := newFixture(t, "billing", "shipping")
	for _, q := range []string{"billing", "shipping"} {
		if err := reg.Bind(q, "orders/created", binding.Direct); err != nil {
			t.Fatalf("Bind(%q): %v", q, err)
		}
	}
	if _, err := r.Publish("orders/created", []byte("order-7")); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Act — nack in billing only.
	d, err := m.Consume(ctx, "billing", "c")
	if err != nil || d == nil {
		t.Fatalf("Consume(billing): d=%v err=%v", d, err)
	}
	if err := m.Nack(ctx, d.ID); err != nil {
		t.Fatalf("Nack: %v", err)
	}

	// Assert — billing redelivers with an incremented count; shipping
	// is untouched and still on its first attempt.
	again, err := m.Consume(ctx, "billing", "c")
	if err != nil || again == nil {
		t.Fatalf("Consume(billing, after nack): d=%v err=%v", again, err)
	}
	if got, want := again.DeliveryCount, int32(2); got != want {
		t.Errorf("billing DeliveryCount: got %d, want %d", got, want)
	}
	ship, err := m.Consume(ctx, "shipping", "c")
	if err != nil || ship == nil {
		t.Fatalf("Consume(shipping): d=%v err=%v", ship, err)
	}
	if got, want := ship.DeliveryCount, int32(1); got != want {
		t.Errorf("shipping DeliveryCount: got %d, want %d — billing's nack leaked", got, want)
	}
}

// TestRegistry_Bind_InvalidFilter_Rejected defers filter syntax
// validation to the router rather than reimplementing it.
func TestRegistry_Bind_InvalidFilter_Rejected(t *testing.T) {
	// Arrange
	_, _, reg := newFixture(t, "billing")

	// Act — '#' in a non-terminal position is invalid MQTT syntax.
	err := reg.Bind("billing", "orders/#/created", binding.Topic)

	// Assert
	if err == nil {
		t.Fatal("got nil error, want a filter-validation failure")
	}
}

// TestRegistry_PublishedRecordCarriesTopic proves the originating
// topic survives into the queued record, so a fan-out consumer can
// tell WHICH matching topic produced the message it is handling —
// the equivalent of SNS putting the topic ARN on the delivered
// message.
func TestRegistry_PublishedRecordCarriesTopic(t *testing.T) {
	// Arrange
	ctx := context.Background()
	r, m, reg := newFixture(t, "audit")
	if err := reg.Bind("audit", "orders/#", binding.Topic); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	// Act
	if _, err := r.Publish("orders/eu/created", []byte("payload")); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	d, err := m.Consume(ctx, "audit", "c")

	// Assert
	if err != nil || d == nil {
		t.Fatalf("Consume: d=%v err=%v", d, err)
	}
	var topic string
	for _, h := range d.Record.Headers {
		if h.Key == binding.HeaderSourceTopic {
			topic = string(h.Value)
		}
	}
	if want := "orders/eu/created"; topic != want {
		t.Errorf("%s header: got %q, want %q", binding.HeaderSourceTopic, topic, want)
	}
}

var _ = proto.Record{}
