package embed

import "sync"

// clientChurn converts the metrics registry's monotonic connection
// totals into per-window deltas for the client.activity event.
//
// It holds only the previous window's baseline. The counters it reads
// are monotonic, so a tick that never runs loses resolution — the next
// window reports the combined churn — but never loses an event
// entirely, which is the right failure mode for a dashboard feed.
// The zero value is the correct starting baseline: the metrics
// registry is created with the broker, so there are never connections
// accepted before the first window that would otherwise be reported as
// a spike.
type clientChurn struct {
	mu           sync.Mutex
	lastAccepted uint64
	lastClosed   uint64
}

// drain returns the churn since the previous call and advances the
// baseline. open is the level at the end of the window, derived from
// the same pair of reads so it agrees with the deltas rather than
// coming from a third, separately-sampled counter.
//
// The mutex guards against FlushActivity (tests) racing the background
// ticker. It is taken once per window, never per connection, so it is
// nowhere near the publish path.
func (c *clientChurn) drain(accepted, closed uint64) (connected, disconnected, open int64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	connected = int64(accepted - c.lastAccepted)
	disconnected = int64(closed - c.lastClosed)
	c.lastAccepted, c.lastClosed = accepted, closed
	return connected, disconnected, int64(accepted - closed)
}
