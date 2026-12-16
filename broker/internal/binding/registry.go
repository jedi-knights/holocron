// Package binding implements the queue-binding routing policy from
// ADR-0008: a durable queue subscribes to a pattern over the single
// topic namespace, and every pub/sub publish matching that pattern is
// copied into the queue.
//
// This is the fan-out-to-durable-queues shape — publish once to
// "orders/created" and have billing, shipping, and analytics each
// receive their own independently-ackable copy, with their own
// visibility timeout, delivery count, and dead-letter queue.
//
// Two binding kinds, per ADR-0008:
//
//   - Direct: exact topic-name match. The default.
//   - Topic:  MQTT-style wildcard match ('+' one level, '#' zero or
//     more trailing levels), consistent with ADR-0004.
//
// AMQP's `fanout` and `headers` exchange types are deliberately
// absent: fanout is N Direct bindings on one pattern (which this
// package supports natively), and headers routing would mean the
// broker inspecting message content, which the broker-stays-dumb rule
// forbids outright.
//
// The Registry deliberately owns no matching logic of its own. A
// binding is a pubsub.Router subscription whose handler publishes into
// a queue, so filter syntax validation, the subject trie, and wildcard
// semantics all come from the one engine that already implements them.
package binding

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/jedi-knights/holocron/broker/internal/pubsub"
	"github.com/jedi-knights/holocron/broker/internal/queue"
	"github.com/jedi-knights/holocron/proto"
)

// HeaderSourceTopic is the record header carrying the topic a
// fan-out message was originally published to. A queue bound with a
// wildcard pattern receives messages from many topics; without this
// the consumer cannot tell them apart. Mirrors the role of the topic
// ARN on an SNS-delivered message.
//
// Under the reserved `holocron.*` prefix (see docs/wire-v1.md) because
// the broker sets it, not the client.
const HeaderSourceTopic = "holocron.binding.topic"

// Kind selects how a binding's pattern is matched against a published
// topic name.
type Kind uint8

const (
	// Direct matches the topic name exactly. ADR-0008's default.
	// Wildcard metacharacters in a Direct pattern are rejected at
	// Bind time rather than matched literally.
	Direct Kind = iota

	// Topic matches using MQTT-style wildcards: '+' for exactly one
	// level, '#' for zero or more trailing levels.
	Topic
)

// String renders the kind as the lowercase token used on the wire and
// in holocronctl output.
func (k Kind) String() string {
	switch k {
	case Direct:
		return "direct"
	case Topic:
		return "topic"
	default:
		return fmt.Sprintf("kind(%d)", uint8(k))
	}
}

// ParseKind maps the wire/CLI token back to a Kind. Returns
// ErrInvalidKind for anything else.
func ParseKind(s string) (Kind, error) {
	switch s {
	case "direct":
		return Direct, nil
	case "topic":
		return Topic, nil
	default:
		return 0, fmt.Errorf("%w: %q (want \"direct\" or \"topic\")", ErrInvalidKind, s)
	}
}

// Sentinel errors a caller can test against via errors.Is.
var (
	// ErrQueueNotFound is returned by Bind when the target queue
	// does not exist. Binding into a hole is rejected for the same
	// reason CreateQueue requires its DLQ to exist first: a
	// misrouted message should fail loudly at configuration time,
	// not vanish at delivery time.
	ErrQueueNotFound = errors.New("binding: queue not found")

	// ErrBindingExists is returned by Bind when (queue, pattern) is
	// already bound. Rejected rather than ignored because a second
	// subscription on the same pattern would double-deliver every
	// matching message into the same queue.
	ErrBindingExists = errors.New("binding: binding already exists")

	// ErrBindingNotFound is returned by Unbind when (queue, pattern)
	// is not bound, so a stale operator script surfaces the mismatch
	// instead of silently succeeding.
	ErrBindingNotFound = errors.New("binding: binding not found")

	// ErrWildcardInDirectBinding is returned by Bind when a Direct
	// pattern contains '+' or '#'. ADR-0004 forbids wildcards in
	// topic names, so such a pattern could never match anything —
	// the caller almost certainly meant Kind=Topic.
	ErrWildcardInDirectBinding = errors.New("binding: direct binding pattern must not contain wildcards")

	// ErrInvalidKind is returned by ParseKind for an unrecognised
	// token.
	ErrInvalidKind = errors.New("binding: invalid binding kind")
)

// Info is one binding, as reported by Bindings.
type Info struct {
	Queue   string
	Pattern string
	Kind    Kind
}

// key identifies a binding. Pattern is part of the identity so one
// queue may be bound to several patterns.
type key struct {
	queue   string
	pattern string
}

// Registry owns the set of active queue bindings and the router
// subscriptions implementing them.
//
// Safe for concurrent use. The mutex guards only the bookkeeping map;
// router and queue-manager calls are made outside it where possible so
// a slow delivery cannot stall an unrelated Bind.
type Registry struct {
	router *pubsub.Router
	queues *queue.Manager

	mu    sync.Mutex
	bound map[key]boundEntry
}

type boundEntry struct {
	kind Kind
	sub  *pubsub.Subscription
}

// NewRegistry wires a Registry over the router whose publishes feed it
// and the queue manager holding the destinations. Both must be
// non-nil; a deployment without one of the two tiers should not
// construct a Registry at all.
func NewRegistry(r *pubsub.Router, m *queue.Manager) *Registry {
	if r == nil || m == nil {
		panic("binding: NewRegistry requires a non-nil router and queue manager")
	}
	return &Registry{
		router: r,
		queues: m,
		bound:  make(map[key]boundEntry),
	}
}

// Bind routes every message published to a topic matching pattern into
// the named queue. The queue must already exist.
//
// Retained-message replay is deliberately suppressed: a queue that
// binds starts receiving new matching messages rather than instantly
// inheriting the router's retained backlog, which it never asked for
// and whose age it cannot see.
func (g *Registry) Bind(queueName, pattern string, kind Kind) error {
	if kind == Direct && strings.ContainsAny(pattern, "+#") {
		return fmt.Errorf("%w: %q", ErrWildcardInDirectBinding, pattern)
	}
	if !g.queues.HasQueue(queueName) {
		return fmt.Errorf("%w: %q", ErrQueueNotFound, queueName)
	}

	k := key{queue: queueName, pattern: pattern}
	g.mu.Lock()
	if _, exists := g.bound[k]; exists {
		g.mu.Unlock()
		return fmt.Errorf("%w: queue %q pattern %q", ErrBindingExists, queueName, pattern)
	}
	// Reserve the slot before subscribing so two concurrent Binds on
	// the same key cannot both install a subscription. A failed
	// Subscribe releases it below.
	g.bound[k] = boundEntry{kind: kind}
	g.mu.Unlock()

	sub, err := g.router.SubscribeOpt(pattern, g.deliver(queueName), false)
	if err != nil {
		g.mu.Lock()
		delete(g.bound, k)
		g.mu.Unlock()
		return fmt.Errorf("binding: subscribe %q: %w", pattern, err)
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	// The reservation may have been removed by a concurrent Unbind
	// while Subscribe was in flight. If so, honour the Unbind.
	if _, stillReserved := g.bound[k]; !stillReserved {
		_ = g.router.Unsubscribe(sub)
		return nil
	}
	g.bound[k] = boundEntry{kind: kind, sub: sub}
	return nil
}

// deliver returns the router handler that copies a matching message
// into queueName.
//
// Publish errors are swallowed: the handler runs inside the router's
// publish path, which has no caller to surface an error to, and a
// pub/sub publish must not fail because one of N bound queues was
// deleted mid-flight. The copy is lost in that case, which is the
// same treatment the pub/sub tier already gives a slow subscriber
// (ADR-0011).
func (g *Registry) deliver(queueName string) pubsub.Handler {
	return func(topic string, payload []byte, _ pubsub.PublishMeta) {
		rec := proto.Record{
			Value: payload,
			Headers: []proto.Header{{
				Key:   HeaderSourceTopic,
				Value: []byte(topic),
			}},
		}
		_ = g.queues.Publish(context.Background(), queueName, rec) // see doc comment: no caller to surface to
	}
}

// Unbind detaches the (queue, pattern) binding. Returns
// ErrBindingNotFound when it was not bound.
func (g *Registry) Unbind(queueName, pattern string) error {
	k := key{queue: queueName, pattern: pattern}
	g.mu.Lock()
	entry, ok := g.bound[k]
	if !ok {
		g.mu.Unlock()
		return fmt.Errorf("%w: queue %q pattern %q", ErrBindingNotFound, queueName, pattern)
	}
	delete(g.bound, k)
	g.mu.Unlock()

	if entry.sub == nil {
		// Unbind raced a Bind that had reserved the slot but not yet
		// subscribed. Bind sees the missing reservation and cleans up
		// its own subscription.
		return nil
	}
	if err := g.router.Unsubscribe(entry.sub); err != nil {
		return fmt.Errorf("binding: unsubscribe %q: %w", pattern, err)
	}
	return nil
}

// UnbindQueue detaches every binding for one queue and returns how
// many were removed. Called when a queue is deleted so its bindings do
// not outlive it.
func (g *Registry) UnbindQueue(queueName string) int {
	g.mu.Lock()
	var subs []*pubsub.Subscription
	for k, entry := range g.bound {
		if k.queue != queueName {
			continue
		}
		if entry.sub != nil {
			subs = append(subs, entry.sub)
		}
		delete(g.bound, k)
	}
	g.mu.Unlock()

	for _, s := range subs {
		_ = g.router.Unsubscribe(s) // best-effort teardown; the bookkeeping is already gone
	}
	return len(subs)
}

// Bindings returns every active binding, sorted by (queue, pattern) so
// operator output is stable across calls.
func (g *Registry) Bindings() []Info {
	g.mu.Lock()
	out := make([]Info, 0, len(g.bound))
	for k, entry := range g.bound {
		out = append(out, Info{Queue: k.queue, Pattern: k.pattern, Kind: entry.kind})
	}
	g.mu.Unlock()

	sort.Slice(out, func(i, j int) bool {
		if out[i].Queue != out[j].Queue {
			return out[i].Queue < out[j].Queue
		}
		return out[i].Pattern < out[j].Pattern
	})
	return out
}
