package embed

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/events"
)

// eventsHandlerPingInterval is how often an idle /events stream
// sends an SSE comment line to keep the connection alive through
// NAT / proxy idle timeouts and let the server notice a dropped
// client via the write error.
const eventsHandlerPingInterval = 15 * time.Second

// eventsHandler streams the broker's lifecycle event bus as
// Server-Sent Events. Each event is encoded as a JSON data frame;
// clients can parse with any SSE library or the stdlib bufio
// Scanner approach.
//
// The handler holds one subscriber per connected client and drops
// events if the subscriber falls behind — same back-pressure
// semantics as the in-process bus. A 15s keepalive comment line
// catches silent drops on idle connections.
func (b *Broker) eventsHandler(w http.ResponseWriter, r *http.Request) {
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
