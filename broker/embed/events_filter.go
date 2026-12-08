package embed

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/jedi-knights/holocron/broker/internal/events"
)

// MaxEventFilterValues caps how many values one /events filter
// parameter accepts. Filter values arrive from the query string and
// become map keys, so the count is bounded at the trust boundary
// rather than trusted: without a cap, `?topic=a&topic=b&...` repeated
// ten thousand times builds a ten-thousand-entry map per subscriber.
//
// The cap is per parameter, not per request. Thirty-two topics is far
// past what a dashboard pane watches at once; a client that needs more
// should drop the filter and discriminate on its own side.
const MaxEventFilterValues = 32

// maxEventFilterValueLen bounds one filter value. Rejected values are
// echoed back in the error message, so this caps that echo as well as
// the map key: without it a caller could post a megabyte-long ?kind=
// and have it reflected verbatim.
const maxEventFilterValueLen = 256

// eventQuery is a parsed /events filter. Each dimension is a set:
// values within one dimension are OR'd, and the dimensions are AND'd
// with each other. An empty set means "no constraint on this
// dimension", so the zero eventQuery matches everything.
type eventQuery struct {
	topics   map[string]struct{}
	kinds    map[events.Kind]struct{}
	accounts map[string]struct{}
}

// empty reports whether the query constrains nothing, which lets the
// handler keep the unfiltered fast path byte-for-byte as it was.
func (q eventQuery) empty() bool {
	return len(q.topics) == 0 && len(q.kinds) == 0 && len(q.accounts) == 0
}

// matches reports whether ev satisfies every constrained dimension.
func (q eventQuery) matches(ev events.Event) bool {
	if len(q.topics) > 0 {
		if _, ok := q.topics[ev.Topic]; !ok {
			return false
		}
	}
	if len(q.kinds) > 0 {
		if _, ok := q.kinds[ev.Kind]; !ok {
			return false
		}
	}
	if len(q.accounts) > 0 {
		if _, ok := q.accounts[ev.Account]; !ok {
			return false
		}
	}
	return true
}

// narrow composes the query with base, which carries the caller's
// entitlement (account scope on the inspection API, nil on the
// unauthenticated metrics port).
//
// The composition is a conjunction, and that is the security property
// this feature rests on: ?account= intersects with what the caller may
// already see, so a tenant passing another account's name receives
// nothing rather than that account's events. A query filter can only
// ever narrow — never widen — and no ordering of the two predicates
// changes that.
//
// Returns nil when there is nothing to apply, so an unfiltered stream
// pays no per-event call.
func (q eventQuery) narrow(base eventFilter) eventFilter {
	switch {
	case q.empty():
		return base
	case base == nil:
		return q.matches
	default:
		return func(ev events.Event) bool {
			return base(ev) && q.matches(ev)
		}
	}
}

// parseEventQuery reads the ?topic=, ?kind= and ?account= filters.
// Each is repeatable. A malformed filter is an error rather than a
// silently-empty stream: a typo'd kind would otherwise produce a
// connection that stays open and never delivers, which is
// indistinguishable from a quiet broker and sends the operator looking
// at the wrong thing.
func parseEventQuery(values url.Values) (eventQuery, error) {
	var q eventQuery

	topics, err := filterValues(values, "topic")
	if err != nil {
		return eventQuery{}, err
	}
	accounts, err := filterValues(values, "account")
	if err != nil {
		return eventQuery{}, err
	}
	kinds, err := filterValues(values, "kind")
	if err != nil {
		return eventQuery{}, err
	}

	q.topics = setOf(topics)
	q.accounts = setOf(accounts)

	if len(kinds) > 0 {
		q.kinds = make(map[events.Kind]struct{}, len(kinds))
		for _, raw := range kinds {
			kind, ok := knownKind(raw)
			if !ok {
				return eventQuery{}, fmt.Errorf(
					"unknown event kind %q; valid kinds are %s",
					raw, strings.Join(kindNames(), ", "))
			}
			q.kinds[kind] = struct{}{}
		}
	}
	return q, nil
}

// filterValues returns the values given for one filter parameter,
// rejecting an empty value and a count past MaxEventFilterValues.
//
// An empty value is rejected rather than treated as "the empty topic /
// account" because the two readings — "unset" and "the record whose
// account really is the empty string" — are indistinguishable in a
// query string, and guessing either way surprises half of callers.
func filterValues(values url.Values, param string) ([]string, error) {
	raw, ok := values[param]
	if !ok {
		return nil, nil
	}
	if len(raw) > MaxEventFilterValues {
		return nil, fmt.Errorf("too many %s filter values: %d given, limit is %d",
			param, len(raw), MaxEventFilterValues)
	}
	for _, v := range raw {
		if v == "" {
			return nil, fmt.Errorf("empty %s filter value; omit the parameter "+
				"to leave %s unfiltered", param, param)
		}
		if len(v) > maxEventFilterValueLen {
			return nil, fmt.Errorf("%s filter value is %d bytes, limit is %d",
				param, len(v), maxEventFilterValueLen)
		}
	}
	return raw, nil
}

func setOf(values []string) map[string]struct{} {
	if len(values) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(values))
	for _, v := range values {
		set[v] = struct{}{}
	}
	return set
}

// knownKind resolves raw against the kinds the broker actually
// publishes. Accepting an arbitrary string here would let a typo
// through as a filter that matches nothing.
func knownKind(raw string) (events.Kind, bool) {
	for _, k := range events.AllKinds {
		if string(k) == raw {
			return k, true
		}
	}
	return "", false
}

func kindNames() []string {
	names := make([]string, 0, len(events.AllKinds))
	for _, k := range events.AllKinds {
		names = append(names, string(k))
	}
	return names
}
