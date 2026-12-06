package pubsub

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// PublishMeta carries side-band information about a published
// message that handlers may need beyond topic + payload. Added in
// M4 slice 24 to support MQTT 5.0's NoLocal (Section 3.8.3.1 bit 2)
// and RetainAsPublished (bit 3) subscription options. Slice 28
// extends it with ExpiresAt for Message Expiry Interval.
type PublishMeta struct {
	// Retained is true when the publish was made with the retain
	// flag or when the handler is firing as part of the retained-
	// replay during Subscribe. MQTT's RetainAsPublished option
	// preserves this bit on outbound delivery; without the option
	// the server rewrites it to 0 (but see ReplayAtSubscribe).
	Retained bool

	// ReplayAtSubscribe distinguishes a retained-replay delivery
	// (handler firing because the subscriber just matched an
	// existing retained message) from a normal fan-out delivery
	// of a currently-live PUBLISH. MQTT 5.0 Section 3.3.1.3
	// requires the server to set Retain=1 on replays regardless
	// of the RetainAsPublished subscription option, so the MQTT
	// listener keys on this bit rather than inspecting Retained
	// alone.
	ReplayAtSubscribe bool

	// Origin opaquely identifies the publisher. Nil for publishes
	// that did not pass through PublishWithOrigin — the native-wire
	// pubsub path does not need identity, so it leaves this zero.
	// MQTT's NoLocal option suppresses delivery when origin equals
	// the subscribing conn's own identity.
	Origin any

	// ExpiresAt is the wall-clock instant after which a QoS 1/2
	// subscriber should drop this delivery instead of holding it
	// (Section 3.3.2.3.3 Message Expiry Interval). Zero-value
	// means "no expiry". Non-MQTT callers leave this zero.
	ExpiresAt time.Time

	// PayloadFormatIndicator (MQTT 5.0 Section 3.3.2.3.2):
	// publisher's hint about the payload shape. 0=unspecified,
	// 1=UTF-8 string. Non-nil values are echoed to subscribers so
	// UTF-8-aware clients can skip decoding when the publisher
	// asserts a non-text payload.
	PayloadFormatIndicator *uint8

	// User-visible publish properties the broker passes through
	// unchanged (Sections 3.3.2.3.4 ContentType, 3.3.2.3.5
	// ResponseTopic, 3.3.2.3.6 CorrelationData). Together these
	// implement MQTT request/response.
	ContentType     *string
	ResponseTopic   *string
	CorrelationData []byte
	CorrelationSet  bool

	// UserProperties (Section 3.3.2.3.7) carries publisher-set
	// UTF-8 key/value pairs. MQTT allows duplicate keys; the
	// broker preserves order on delivery. Opaque []PublishUserProp
	// so the pubsub package does not depend on an MQTT-specific
	// shape.
	UserProperties []PublishUserProp
}

// PublishUserProp is one entry in PublishMeta.UserProperties.
type PublishUserProp struct {
	Key   string
	Value string
}

// Handler is called for every published message that matches a
// subscription's filter. The topic is the concrete published name
// (never a wildcard); payload is the raw byte body. Handlers run
// synchronously on the publisher's goroutine — a slow handler slows
// the publisher. ADR-0011 adds a bounded-buffer indirection + slow-
// consumer drop policy on top of this synchronous call.
type Handler func(topic string, payload []byte, meta PublishMeta)

// Subscription is the handle returned by Subscribe. Pass it to
// Unsubscribe to remove the subscriber from the router.
type Subscription struct {
	ID      uint64
	Filter  string
	handler Handler

	// shared is true when Filter begins with "$share/{group}/" —
	// MQTT 5.0 Section 4.8.2's shared-subscription format. The
	// subscription is stored in a separate per-group set outside
	// the main trie; each matching publish delivers to exactly
	// one group member (round-robin).
	shared       bool
	sharedGroup  string
	sharedFilter string // actual filter minus the "$share/{group}/" prefix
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

	// retained stores the last payload published with retain=true
	// per concrete topic (MQTT 5.0 §3.3.1.3 + ADR-0002). Guarded
	// by mu alongside the trie. Delivery to new subscribers that
	// match the retained topic happens inside Subscribe's write
	// lock to avoid a lost-retain race where a Publish between
	// Subscribe's register + replay would double-deliver.
	retained map[string][]byte

	// sharedGroups holds MQTT 5.0 Section 4.8.2 shared
	// subscriptions keyed by "{group}\x00{filter}". Each publish
	// that matches a group's filter picks exactly one of the
	// group's subscribers (round-robin) — load-balancing
	// semantics identical to a queue with multiple consumers.
	sharedGroups map[string]*sharedGroup
}

// sharedGroup owns one MQTT shared-subscription group: the list of
// subscribers in the group plus a monotonic cursor that drives the
// round-robin picker. Section 4.8.2 does not mandate round-robin
// explicitly but requires each message to land on "one and only one"
// subscriber in the group; round-robin is the simplest fair policy.
//
// cursor is atomic because non-retain publishes hold only the
// Router's RLock — the group's subs slice is read-only under the
// RLock, but the cursor must be mutable without promotion.
type sharedGroup struct {
	group  string
	filter string
	subs   []*Subscription
	cursor atomic.Uint64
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
	return &Router{
		root:         &node{children: map[string]*node{}},
		retained:     make(map[string][]byte),
		sharedGroups: make(map[string]*sharedGroup),
	}
}

// sharedPrefix is the fixed "$share/" prefix MQTT 5.0 Section 4.8.2
// uses to tag shared-subscription filters.
const sharedPrefix = "$share/"

// parseSharedFilter splits "$share/{group}/{filter}" into its two
// components. Returns ok=false for any filter that does not start
// with $share/, an empty group, a group containing wildcards, or
// an empty actual filter.
func parseSharedFilter(filter string) (group, actual string, ok bool) {
	if !strings.HasPrefix(filter, sharedPrefix) {
		return "", "", false
	}
	rest := filter[len(sharedPrefix):]
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 || slash == len(rest)-1 {
		return "", "", false
	}
	g := rest[:slash]
	a := rest[slash+1:]
	if strings.ContainsAny(g, "+#") {
		return "", "", false
	}
	return g, a, true
}

func sharedGroupKey(group, filter string) string {
	return group + "\x00" + filter
}

// Subscribe is Subscribe with retained-message replay on. See
// SubscribeOpt for the configurable form.
func (r *Router) Subscribe(filter string, handler Handler) (*Subscription, error) {
	return r.SubscribeOpt(filter, handler, true)
}

// SubscribeOpt registers handler against filter. Returns the
// Subscription handle so the caller can Unsubscribe. Filter follows
// MQTT 5.0 Section 4.7 syntax: '/'-separated levels, '+' matches one
// level, '#' matches zero or more trailing levels. Empty filter and
// filters with '#' in a non-terminal position are rejected.
//
// replayRetained=true (the default via Subscribe) invokes handler
// for every retained message whose topic matches filter, under the
// router's write lock so a concurrent Publish cannot interleave a
// duplicate delivery. MQTT 5.0 Section 3.8.3.1's RetainHandling=2
// uses replayRetained=false to suppress the replay.
func (r *Router) SubscribeOpt(filter string, handler Handler, replayRetained bool) (*Subscription, error) {
	// Shared subscriptions carry an extra "$share/{group}/" prefix
	// in front of an otherwise-normal filter (MQTT Section 4.8.2).
	// Parse the prefix off, validate the inner filter via the same
	// path normal subscriptions use, and register the subscription
	// in the shared-groups map instead of the main trie. Any filter
	// that starts with "$share/" but does not parse cleanly is a
	// malformed shared subscription — not a legal plain filter that
	// happens to begin with $share.
	if strings.HasPrefix(filter, sharedPrefix) {
		group, actual, ok := parseSharedFilter(filter)
		if !ok {
			return nil, fmt.Errorf("%w: malformed shared filter %q", ErrInvalidFilter, filter)
		}
		if err := validateFilter(actual); err != nil {
			return nil, err
		}
		s := &Subscription{
			ID:           r.nextID.Add(1),
			Filter:       filter,
			handler:      handler,
			shared:       true,
			sharedGroup:  group,
			sharedFilter: actual,
		}
		key := sharedGroupKey(group, actual)
		r.mu.Lock()
		defer r.mu.Unlock()
		g, ok := r.sharedGroups[key]
		if !ok {
			g = &sharedGroup{group: group, filter: actual}
			r.sharedGroups[key] = g
		}
		g.subs = append(g.subs, s)
		// Note: retained-message replay is deliberately skipped for
		// shared subscriptions. Section 4.8.2 is silent on retained
		// semantics within a group; replay-once-per-group would race
		// with the round-robin picker across existing group members
		// and the simplest correct behavior is to skip it entirely.
		return s, nil
	}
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
			if replayRetained {
				r.replayRetainedLocked(filter, handler)
			}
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
	if replayRetained {
		r.replayRetainedLocked(filter, handler)
	}
	return s, nil
}

// replayRetainedLocked invokes handler for every retained message
// whose topic matches filter. Caller holds r.mu (write lock) so no
// concurrent Publish can race.
func (r *Router) replayRetainedLocked(filter string, handler Handler) {
	if len(r.retained) == 0 {
		return
	}
	for topic, payload := range r.retained {
		if topicMatchesFilter(topic, filter) {
			handler(topic, payload, PublishMeta{Retained: true, ReplayAtSubscribe: true})
		}
	}
}

// Unsubscribe removes s from the router. Returns ErrUnknownSubscription
// if s was never registered or already removed. Idempotent callers can
// test with errors.Is and treat it as success.
func (r *Router) Unsubscribe(s *Subscription) error {
	if s == nil {
		return ErrUnknownSubscription
	}
	if s.shared {
		key := sharedGroupKey(s.sharedGroup, s.sharedFilter)
		r.mu.Lock()
		defer r.mu.Unlock()
		g, ok := r.sharedGroups[key]
		if !ok {
			return ErrUnknownSubscription
		}
		if !removeSub(&g.subs, s.ID) {
			return ErrUnknownSubscription
		}
		if len(g.subs) == 0 {
			delete(r.sharedGroups, key)
		}
		return nil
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
	return r.publish(topic, payload, PublishMeta{})
}

// RetainedCount returns the number of topics currently holding a
// retained message. Read-only — used by observability metrics
// (MQTT 5.0 $SYS/broker/retained/count) and by tests. Safe for
// concurrent use with any other router call.
func (r *Router) RetainedCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.retained)
}

// PublishRetained publishes and simultaneously stores payload as the
// retained message for topic (MQTT 5.0 §3.3.1.3 + ADR-0002). New
// subscribers whose filters match topic receive the retained payload
// on Subscribe. An empty (nil or zero-length) payload with retain=true
// clears the retained message for the topic — the "delete retained"
// convention from MQTT.
func (r *Router) PublishRetained(topic string, payload []byte) (int, error) {
	return r.publish(topic, payload, PublishMeta{Retained: true})
}

// PublishWithOrigin publishes with a caller-supplied opaque identity
// surfaced to each handler as PublishMeta.Origin. MQTT's NoLocal
// subscription option (Section 3.8.3.1 bit 2) uses this to suppress
// delivery back to the publishing conn.
func (r *Router) PublishWithOrigin(topic string, payload []byte, origin any, retained bool) (int, error) {
	return r.publish(topic, payload, PublishMeta{Origin: origin, Retained: retained})
}

// PublishWithMeta is the general-purpose entry for callers that
// need to set arbitrary PublishMeta fields on the delivery. MQTT's
// Message Expiry Interval + Payload Format Indicator wire through
// here.
func (r *Router) PublishWithMeta(topic string, payload []byte, meta PublishMeta) (int, error) {
	return r.publish(topic, payload, meta)
}

// publish is the internal entry every public publish variant routes
// through. meta.Retained=true updates the retained store under the
// write lock so Subscribe's replay sees the new state coherently.
func (r *Router) publish(topic string, payload []byte, meta PublishMeta) (int, error) {
	if err := validateTopic(topic); err != nil {
		return 0, err
	}
	levels := strings.Split(topic, "/")
	// Take the write lock when we need to mutate retained; read lock
	// otherwise. Keeps concurrent non-retain publishes parallel.
	if meta.Retained {
		r.mu.Lock()
		defer r.mu.Unlock()
		if len(payload) == 0 {
			delete(r.retained, topic)
		} else {
			// Copy so callers mutating payload after return
			// cannot corrupt stored state.
			stored := make([]byte, len(payload))
			copy(stored, payload)
			r.retained[topic] = stored
		}
	} else {
		r.mu.RLock()
		defer r.mu.RUnlock()
	}
	var count int
	r.walkLocked(r.root, levels, 0, topic, payload, meta, &count, startsWithDollar(topic))
	// Shared subscriptions sit outside the main trie: iterate each
	// active group, test the group's filter against this topic, and
	// round-robin a single delivery when it matches. The group
	// cursor is incremented even when the pick is identical (empty
	// group was impossible — Unsubscribe deletes empty groups). The
	// cursor is guarded by r.mu like every other field; we already
	// hold either the read or write lock here.
	for _, g := range r.sharedGroups {
		if len(g.subs) == 0 {
			continue
		}
		if !topicMatchesFilter(topic, g.filter) {
			continue
		}
		n := g.cursor.Add(1) - 1
		pick := g.subs[int(n%uint64(len(g.subs)))]
		pick.handler(topic, payload, meta)
		count++
	}
	return count, nil
}

// walkLocked recurses through the trie, invoking handlers at every
// node that matches the current prefix of levels. isDollar=true
// suppresses root-level '+' and '#' matches per MQTT 5.0 §4.7.2.
func (r *Router) walkLocked(n *node, levels []string, depth int, topic string, payload []byte, meta PublishMeta, count *int, isDollar bool) {
	if n == nil {
		return
	}
	// '#' at the current depth captures everything from here down,
	// INCLUDING the zero-levels-deeper case. MQTT 5.0 §4.7.1:
	// "The multi-level wildcard character MUST be specified either
	// on its own or following a topic level separator".
	if n.hash != nil && (depth != 0 || !isDollar) {
		for _, s := range n.hash.subs {
			s.handler(topic, payload, meta)
			*count++
		}
	}
	if depth == len(levels) {
		// Reached end of topic. Any subs on this exact node match.
		for _, s := range n.subs {
			s.handler(topic, payload, meta)
			*count++
		}
		return
	}
	level := levels[depth]
	// Concrete-child match.
	if child, ok := n.children[level]; ok {
		r.walkLocked(child, levels, depth+1, topic, payload, meta, count, isDollar)
	}
	// '+' single-level wildcard; MQTT §4.7.2 blocks it at root for $topics.
	if n.plus != nil && (depth != 0 || !isDollar) {
		r.walkLocked(n.plus, levels, depth+1, topic, payload, meta, count, isDollar)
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

// topicMatchesFilter reports whether a concrete publish topic matches
// an MQTT-style filter. Used by the retained-message replay path on
// Subscribe. Pure function — no trie walk, works level-by-level.
// Applies the §4.7.2 '$'-prefix guard: root-level '+' / '#' do not
// match '$'-prefixed topics.
func topicMatchesFilter(topic, filter string) bool {
	topicLevels := strings.Split(topic, "/")
	filterLevels := strings.Split(filter, "/")
	isDollar := startsWithDollar(topic)
	return matchLevels(topicLevels, filterLevels, isDollar)
}

// matchLevels is the recursive worker for topicMatchesFilter. Called
// with the remaining topic + filter level slices; isDollarRoot is
// true on the first call iff topic begins with '$'.
func matchLevels(topicLevels, filterLevels []string, isDollarRoot bool) bool {
	if len(filterLevels) == 0 {
		return len(topicLevels) == 0
	}
	f := filterLevels[0]
	if f == "#" {
		// '#' at root level does not match '$'-prefixed topics.
		if isDollarRoot && len(filterLevels) == 1 {
			// '#' alone matches everything except '$' at root.
			return false
		}
		// '#' matches zero or more trailing levels.
		return true
	}
	if len(topicLevels) == 0 {
		return false
	}
	t := topicLevels[0]
	if f == "+" {
		if isDollarRoot {
			return false
		}
		return matchLevels(topicLevels[1:], filterLevels[1:], false)
	}
	if f != t {
		return false
	}
	return matchLevels(topicLevels[1:], filterLevels[1:], false)
}
