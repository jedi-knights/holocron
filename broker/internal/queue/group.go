package queue

import "github.com/jedi-knights/holocron/proto"

// groupState is one message group's pending backlog plus its in-flight
// count. Affinity is the invariant that inflight never exceeds 1: while
// a group has an unacked delivery, Consume refuses to hand out the next
// message in that group, which is what makes strict per-group ordering
// survive competing consumers.
//
// The count is an int rather than a bool so a future "max N in flight
// per group" knob does not need a type change, and so a double-release
// bug shows up as a negative count in tests rather than silently
// unblocking a group early.
type groupState struct {
	pending  []pendingRec
	inflight int
}

// deliverable reports whether this group can hand out its next message.
func (g *groupState) deliverable() bool {
	return g.inflight == 0 && len(g.pending) > 0
}

// retired reports whether the group can be dropped from the registry:
// nothing pending and nothing outstanding.
func (g *groupState) retired() bool {
	return g.inflight == 0 && len(g.pending) == 0
}

// nextGroupLocked picks the group whose head should be delivered next,
// or "" when no group is deliverable. Caller holds the Manager's mutex.
//
// Walks groupOrder, which is in first-arrival order, so groups are
// served fairly rather than by map iteration order. The walk stops at
// the first deliverable group, so the common case is O(1); the worst
// case is O(blocked groups), and a group is only blocked while it has
// an in-flight delivery, so that bound is the number of outstanding
// deliveries — not the number of pending messages.
func (q *queueState) nextGroupLocked() string {
	for _, name := range q.groupOrder {
		g, ok := q.groups[name]
		if !ok {
			continue
		}
		if g.deliverable() {
			return name
		}
	}
	return ""
}

// appendGroupLocked adds r to the named group's backlog, registering
// the group (and its position in the fairness order) on first use.
// Caller holds the Manager's mutex.
func (q *queueState) appendGroupLocked(name string, r pendingRec) {
	g, ok := q.groups[name]
	if !ok {
		g = &groupState{}
		q.groups[name] = g
		q.groupOrder = append(q.groupOrder, name)
	}
	g.pending = append(g.pending, r)
}

// requeueGroupHeadLocked puts r back at the HEAD of its group so a
// nacked or reclaimed message is retried before any later message in
// the same group. Without this, a retry could be overtaken and the
// group's ordering guarantee would be silently broken.
// Caller holds the Manager's mutex.
func (q *queueState) requeueGroupHeadLocked(name string, r pendingRec) {
	g, ok := q.groups[name]
	if !ok {
		g = &groupState{}
		q.groups[name] = g
		q.groupOrder = append(q.groupOrder, name)
	}
	g.pending = append([]pendingRec{r}, g.pending...)
}

// releaseGroupLocked decrements a group's in-flight count and retires
// the group when it has no work left. Called from every path that
// removes a delivery from flight — ack, nack, dead-letter, and
// visibility-timeout reclaim. A path that forgets to call it wedges
// the group permanently, so the call sites are deliberately
// centralised alongside releaseCreditLocked.
// Caller holds the Manager's mutex.
func (q *queueState) releaseGroupLocked(name string) {
	if name == "" {
		return
	}
	g, ok := q.groups[name]
	if !ok {
		return
	}
	if g.inflight > 0 {
		g.inflight--
	}
	if g.retired() {
		delete(q.groups, name)
		q.dropFromGroupOrderLocked(name)
	}
}

// dropFromGroupOrderLocked removes name from the fairness order,
// preserving the relative order of the rest so long-waiting groups do
// not lose their place. Caller holds the Manager's mutex.
func (q *queueState) dropFromGroupOrderLocked(name string) {
	for i, n := range q.groupOrder {
		if n != name {
			continue
		}
		q.groupOrder = append(q.groupOrder[:i], q.groupOrder[i+1:]...)
		return
	}
}

// groupFromHeaders returns the message group carried by the reserved
// holocron.queue.group header, or "" when the record carries none.
// The last occurrence wins, matching how the broker resolves the other
// reserved holocron.* headers.
func groupFromHeaders(headers []proto.Header) string {
	group := ""
	for _, h := range headers {
		if h.Key == proto.HeaderQueueGroup {
			group = string(h.Value)
		}
	}
	return group
}
