package pubsub

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
)

// Handler is called for every published message that matches a
// subscription's filter. The topic is the concrete published name
// (never a wildcard); payload is the raw byte body. Handlers run
// synchronously on the publisher's goroutine — a slow handler slows
// the publisher. Slice 4 adds a bounded-buffer indirection + slow-
// consumer drop policy per ADR-0011.
type Handler func(topic string, payload []byte)

// Subscription is the handle returned by Subscribe. Pass it to
// Unsubscribe to remove the subscriber from the router.
type Subscription struct {
	ID      uint64
	Filter  string
	handler Handler
}

// Sentinel errors a caller can test via errors.Is.
var (
	// ErrInvalidFilter is returned by Subscribe when the filter is
	// malformed per MQTT 5.0 Section 4.7: '#' must be the final
	// level, '+' and '#' cannot share a level with other
	// characters, and an empty filter is rejected.
	ErrInvalidFilter = errors.New("pubsub: invalid filter")

	// ErrInvalidTopic is returned by Publish when the topic carries
	// a wildcard character. Publication targets must be concrete.
	ErrInvalidTopic = errors.New("pubsub: invalid topic")

	// ErrUnknownSubscription is returned by Unsubscribe when the
	// supplied Subscription is not registered (either never was or
	// already removed).
	ErrUnknownSubscription = errors.New("pubsub: unknown subscription")
)

// Router is the in-memory subject-tree router. One per broker process.
//
// Concurrency: Subscribe / Unsubscribe / Publish are safe to call
// concurrently from any number of goroutines. The router uses one
// RWMutex to guard the trie; subscribe + unsubscribe take the write
// lock briefly, publish takes the read lock while it walks + invokes
// handlers. Handlers run under the read lock so a slow handler
// blocks concurrent subscribe / unsubscribe — slice 4 lifts this
// restriction by moving handler invocation off the critical section.
type Router struct {
	mu     sync.RWMutex
	root   *node
	nextID atomic.Uint64
}

// node is one level of the subject tree. children[name] descends to
// the child that matches that exact level; plus is the '+' single-
// level wildcard child; hash is the '#' multi-level wildcard child
// (always a leaf for subscriber registration purposes).
//
// subs holds every Subscription whose filter ends at this node.
// Matching a published topic to subscribers accumulates subs along
// every path consistent with the topic's level sequence.
type node struct {
	children map[string]*node
	plus     *node
	hash     *node // '#' terminates filter; its subs apply to every topic reaching this node or deeper
	subs     []*Subscription
}

// NewRouter constructs an empty Router.
func NewRouter() *Router {
	return &Router{root: &node{children: map[string]*node{}}}
}

// Subscribe registers handler against filter. Returns the
// Subscription handle so the caller can Unsubscribe. Filter follows
// MQTT 5.0 Section 4.7 syntax: '/'-separated levels, '+' matches one
// level, '#' matches zero or more trailing levels. Empty filter and
// filters with '#' in a non-terminal position are rejected.
func (r *Router) Subscribe(filter string, handler Handler) (*Subscription, error) {
	if err := validateFilter(filter); err != nil {
		return nil, err
	}
	s := &Subscription{
		ID:      r.nextID.Add(1),
		Filter:  filter,
		handler: handler,
	}
	levels := strings.Split(filter, "/")
	r.mu.Lock()
	defer r.mu.Unlock()
	cur := r.root
	for i, level := range levels {
		switch level {
		case "+":
			if cur.plus == nil {
				cur.plus = &node{children: map[string]*node{}}
			}
			cur = cur.plus
		case "#":
			// '#' is validated as terminal in validateFilter.
			if cur.hash == nil {
				cur.hash = &node{children: map[string]*node{}}
			}
			cur.hash.subs = append(cur.hash.subs, s)
			return s, nil
		default:
			next, ok := cur.children[level]
			if !ok {
				next = &node{children: map[string]*node{}}
				cur.children[level] = next
			}
			cur = next
		}
		// After consuming the last level (non-hash case), cur is
		// the node where this filter's subscribers live.
		if i == len(levels)-1 && level != "#" {
			cur.subs = append(cur.subs, s)
		}
	}
	return s, nil
}

// Unsubscribe removes s from the router. Returns ErrUnknownSubscription
// if s was never registered or already removed. Idempotent callers can
// test with errors.Is and treat it as success.
func (r *Router) Unsubscribe(s *Subscription) error {
	if s == nil {
		return ErrUnknownSubscription
	}
	levels := strings.Split(s.Filter, "/")
	r.mu.Lock()
	defer r.mu.Unlock()
	cur := r.root
	for _, level := range levels {
		switch level {
		case "+":
			if cur.plus == nil {
				return ErrUnknownSubscription
			}
			cur = cur.plus
		case "#":
			if cur.hash == nil {
				return ErrUnknownSubscription
			}
			if !removeSub(&cur.hash.subs, s.ID) {
				return ErrUnknownSubscription
			}
			return nil
		default:
			next, ok := cur.children[level]
			if !ok {
				return ErrUnknownSubscription
			}
			cur = next
		}
	}
	if !removeSub(&cur.subs, s.ID) {
		return ErrUnknownSubscription
	}
	return nil
}

// removeSub removes the subscription with the supplied ID from slice
// in place. Returns true iff it was found.
func removeSub(subs *[]*Subscription, id uint64) bool {
	for i, s := range *subs {
		if s.ID == id {
			// Order-preserving delete so dispatch order stays
			// consistent with subscribe order.
			*subs = append((*subs)[:i], (*subs)[i+1:]...)
			return true
		}
	}
	return false
}

// Publish delivers payload to every subscriber whose filter matches
// topic. Returns the number of handlers invoked.
//
// Topics with wildcard characters are rejected — the publisher must
// name a concrete destination. Topics beginning with '$' are matched
// against subscribers specifically — per MQTT 5.0 Section 4.7.2, root-
// level '+' and '#' wildcards do NOT match topics that start with '$'.
func (r *Router) Publish(topic string, payload []byte) (int, error) {
	if err := validateTopic(topic); err != nil {
		return 0, err
	}
	levels := strings.Split(topic, "/")
	r.mu.RLock()
	defer r.mu.RUnlock()
	var count int
	r.walkLocked(r.root, levels, 0, topic, payload, &count, startsWithDollar(topic))
	return count, nil
}

// walkLocked recurses through the trie, invoking handlers at every
// node that matches the current prefix of levels. isDollar=true
// suppresses root-level '+' and '#' matches per MQTT 5.0 §4.7.2.
func (r *Router) walkLocked(n *node, levels []string, depth int, topic string, payload []byte, count *int, isDollar bool) {
	if n == nil {
		return
	}
	// '#' at the current depth captures everything from here down,
	// INCLUDING the zero-levels-deeper case. MQTT 5.0 §4.7.1:
	// "The multi-level wildcard character MUST be specified either
	// on its own or following a topic level separator".
	if n.hash != nil && (depth != 0 || !isDollar) {
		for _, s := range n.hash.subs {
			s.handler(topic, payload)
			*count++
		}
	}
	if depth == len(levels) {
		// Reached end of topic. Any subs on this exact node match.
		for _, s := range n.subs {
			s.handler(topic, payload)
			*count++
		}
		return
	}
	level := levels[depth]
	// Concrete-child match.
	if child, ok := n.children[level]; ok {
		r.walkLocked(child, levels, depth+1, topic, payload, count, isDollar)
	}
	// '+' single-level wildcard; MQTT §4.7.2 blocks it at root for $topics.
	if n.plus != nil && (depth != 0 || !isDollar) {
		r.walkLocked(n.plus, levels, depth+1, topic, payload, count, isDollar)
	}
}

// Size returns the current subscriber count across every filter —
// useful for tests and the slice-6 holocronctl pubsub tree command.
func (r *Router) Size() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var count int
	countSubs(r.root, &count)
	return count
}

func countSubs(n *node, count *int) {
	if n == nil {
		return
	}
	*count += len(n.subs)
	for _, child := range n.children {
		countSubs(child, count)
	}
	countSubs(n.plus, count)
	if n.hash != nil {
		*count += len(n.hash.subs)
	}
}

// FilterInfo aggregates one filter's subscriber count for operator-
// facing introspection. Multiple subscribers on the same filter
// collapse to a single FilterInfo with Count > 1.
type FilterInfo struct {
	Filter string
	Count  int
}

// Subscriptions returns a sorted snapshot of every active filter and
// its subscriber count. Taken under the router's RLock; publish and
// subscribe traffic continues concurrently. Used by the slice-6
// `holocronctl pubsub tree` command for introspection.
func (r *Router) Subscriptions() []FilterInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	counts := make(map[string]int)
	collectFilters(r.root, counts)
	out := make([]FilterInfo, 0, len(counts))
	for f, c := range counts {
		out = append(out, FilterInfo{Filter: f, Count: c})
	}
	sortFilterInfos(out)
	return out
}

// collectFilters walks the trie and accumulates subscriber counts
// keyed by filter string. Each Subscription knows its own filter so
// the walk only needs to visit nodes that hold subs — a plain depth-
// first traversal.
func collectFilters(n *node, counts map[string]int) {
	if n == nil {
		return
	}
	for _, s := range n.subs {
		counts[s.Filter]++
	}
	for _, child := range n.children {
		collectFilters(child, counts)
	}
	collectFilters(n.plus, counts)
	if n.hash != nil {
		for _, s := range n.hash.subs {
			counts[s.Filter]++
		}
	}
}

// sortFilterInfos sorts the slice by Filter ascending for deterministic
// test output + stable CLI display.
func sortFilterInfos(xs []FilterInfo) {
	// Insertion sort — the subscriber count is bounded and the
	// slice stays small in practice (one entry per unique filter).
	for i := 1; i < len(xs); i++ {
		j := i
		for j > 0 && xs[j-1].Filter > xs[j].Filter {
			xs[j-1], xs[j] = xs[j], xs[j-1]
			j--
		}
	}
}

// validateFilter enforces the filter syntax before touching the trie.
// Per MQTT 5.0 Section 4.7.1:
//   - '#' MUST be the last character of the filter, preceded by '/'
//     or be the entire filter.
//   - '+' and '#' MUST occupy an entire level (no mixing with
//     other characters in the same level).
//   - Zero-length filters are invalid.
func validateFilter(filter string) error {
	if filter == "" {
		return fmt.Errorf("%w: empty filter", ErrInvalidFilter)
	}
	levels := strings.Split(filter, "/")
	for i, level := range levels {
		switch {
		case level == "+":
			continue
		case level == "#":
			if i != len(levels)-1 {
				return fmt.Errorf("%w: '#' must be the final level in %q", ErrInvalidFilter, filter)
			}
		case strings.ContainsAny(level, "+#"):
			return fmt.Errorf("%w: '+' and '#' must occupy an entire level in %q", ErrInvalidFilter, filter)
		case level == "":
			// Empty levels (e.g. "a//b" or leading/trailing '/')
			// are technically legal in MQTT 5.0 but discouraged;
			// the router accepts them so subscribers using the
			// one-namespace unified model (ADR-0004) can mirror
			// log-topic names verbatim.
			continue
		}
	}
	return nil
}

// validateTopic rejects wildcards on the publish side — a publisher
// names a concrete destination, not a pattern.
func validateTopic(topic string) error {
	if topic == "" {
		return fmt.Errorf("%w: empty topic", ErrInvalidTopic)
	}
	if strings.ContainsAny(topic, "+#") {
		return fmt.Errorf("%w: wildcard characters not allowed in publish topic %q", ErrInvalidTopic, topic)
	}
	return nil
}

func startsWithDollar(topic string) bool {
	return len(topic) > 0 && topic[0] == '$'
}
