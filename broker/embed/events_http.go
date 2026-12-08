package embed

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/broker/internal/events"
)

// eventsHandlerPingInterval is how often an idle /events stream
// sends an SSE comment line to keep the connection alive through
// NAT / proxy idle timeouts and let the server notice a dropped
// client via the write error.
const eventsHandlerPingInterval = 15 * time.Second

// eventFilter reports whether an event should reach a subscriber.
// A nil filter passes everything.
type eventFilter func(events.Event) bool

// eventsHandler streams every event, unfiltered. Serves the
// unauthenticated /events route on the metrics listener.
func (b *Broker) eventsHandler(w http.ResponseWriter, r *http.Request) {
	b.eventsHandlerFor(nil)(w, r)
}

// accountScopedEventsHandler streams only the events p is entitled to
// see. Serves /api/v1/events on the inspection API, where the caller is
// authenticated and may be a tenant.
//
// Filtering happens after the receive, never inside Bus.Publish: a
// per-subscriber predicate evaluated under the bus read lock would move
// that work onto the publishing goroutine, which is the broker's hot
// path. The cost is that a filtered-out event still consumed a buffer
// slot — the right trade, since the alternative taxes every produce.
func (b *Broker) accountScopedEventsHandler(w http.ResponseWriter, r *http.Request, p auth.Principal) {
	b.eventsHandlerFor(func(ev events.Event) bool {
		return auth.AccountVisible(p.Account, ev.Account)
	})(w, r)
}

// eventsHandlerFor streams the broker's lifecycle event bus as
// Server-Sent Events, passing each event through filter and through
// any ?topic= / ?kind= / ?account= query filter the caller supplied.
// The two compose as a conjunction, so the query narrows filter and
// cannot widen it. Each event is
// encoded as a JSON data frame; clients can parse with any SSE library
// or the stdlib bufio Scanner approach.
//
// The handler holds one subscriber per connected client and drops
// events if the subscriber falls behind — same back-pressure
// semantics as the in-process bus. A 15s keepalive comment line
// catches silent drops on idle connections.
func (b *Broker) eventsHandlerFor(filter eventFilter) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b.serveEvents(w, r, filter)
	}
}

func (b *Broker) serveEvents(w http.ResponseWriter, r *http.Request, filter eventFilter) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}
	bus := b.eventBus
	if bus == nil {
		http.Error(w, "events not configured on this broker", http.StatusServiceUnavailable)
		return
	}
	// Parse before writing any header: a rejected filter must come back
	// as a plain 400, not as an SSE stream that opens and then dies.
	// narrow composes the query with filter as a conjunction, so a
	// ?account= can only intersect the caller's entitlement, never
	// replace it.
	query, err := parseEventQuery(r.URL.Query())
	if err != nil {
		http.Error(w, sanitize(err), http.StatusBadRequest)
		return
	}
	filter = query.narrow(filter)
	// Overrides the inspection API's shared security middleware, which
	// sets application/json + no-store on every route. Set (not Add)
	// so the JSON content type is replaced rather than appended; the
	// middleware's X-Content-Type-Options: nosniff is untouched and
	// still applies.
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no") // disable nginx buffering

	ch, unsubscribe := bus.Subscribe()
	defer unsubscribe()

	// Write an initial comment line so clients see the stream is
	// live even before the first event. Flush to confirm the TCP
	// write actually leaves the socket.
	if _, err := fmt.Fprintf(w, ": holocron events stream opened\n\n"); err != nil {
		return
	}
	flusher.Flush()

	ping := time.NewTicker(eventsHandlerPingInterval)
	defer ping.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if filter != nil && !filter(ev) {
				continue
			}
			if err := writeSSEEvent(w, flusher, ev); err != nil {
				return
			}
		case <-ping.C:
			if _, err := fmt.Fprintf(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

// writeSSEEvent encodes one lifecycle event as a single SSE
// `data:` frame. Returns the first write error encountered — the
// caller returns on error so the client's disconnection ends the
// handler.
func writeSSEEvent(w http.ResponseWriter, flusher http.Flusher, ev events.Event) error {
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Kind, payload); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}
