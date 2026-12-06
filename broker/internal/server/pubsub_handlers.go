package server

import (
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/pubsub"
	"github.com/jedi-knights/holocron/broker/internal/session"
	"github.com/jedi-knights/holocron/proto"
)

// pubsubState is the per-server state owning the subject-tree router
// plus per-connection subscription book-keeping that delivers messages
// back through the long-poll Subscribe response. Nil when the broker
// was not configured with a pub/sub tier — the three pub/sub opcodes
// surface StatusInvalidRequest in that case.
// defaultPubSubSessionExpiry is the fallback expiry window used when
// a QoS 1 Subscribe promotes a session into the Store without a
// client-declared interval. One hour is long enough for brief
// reconnects + short enough that abandoned clients get swept. M3
// slice 6's OpSessionConnect lets the client declare its own.
const defaultPubSubSessionExpiry = time.Hour

type pubsubState struct {
	router      *pubsub.Router
	bufferSize  int
	dropCounter *atomic.Int64
	// sessions is the optional broker-level session store used to
	// promote subscriptions to QoS 1 (M3 slice 3). Nil disables QoS
	// 1; Subscribe requests carrying a SessionID surface
	// StatusInvalidRequest with a "not configured" message.
	sessions *session.Store

	mu          sync.Mutex
	subscribers map[subscriberKey]*pubsubSubscriber
}

// subscriberKey is the compound key for one subscription.
//
// For QoS 0 (ephemeral): sessionID is empty and connID is the
// per-connection identifier serveConn allocates. On conn disconnect
// the entry is dropped.
//
// For QoS 1 (session-promoted durable buffer, M3 slice 3): sessionID
// is non-empty and connID is zero. The entry survives conn
// disconnect so a reconnect with the same (sessionID, SubscriptionID)
// resumes the same buffer.
type subscriberKey struct {
	connID    uint64
	id        uint64
	sessionID string
}

// pubsubSubscriber owns one subscription's bounded delivery buffer
// plus the router subscription handle. Slow-consumer policy per
// ADR-0011: a full buffer on message arrival drops the incoming
// message and increments the broker's pub/sub drop metric.
//
// For QoS 1 (session-promoted) subscribers, connID is the current
// owning connection; a zero value means the subscriber is detached
// (survives disconnect until session expiry). QoS 0 subscribers
// always have a non-zero connID matching the serveConn that
// created them.
type pubsubSubscriber struct {
	sub    *pubsub.Subscription
	filter string

	mu      sync.Mutex
	buf     []proto.PubSubMessage
	cap     int
	dropped int64
	connID  uint64
	// signal wakes any goroutine waiting in a long-poll Subscribe
	// when a new message lands. Buffered(1) so a signal never
	// blocks the publish-side handler.
	signal chan struct{}
}

func newPubSubState(r *pubsub.Router, bufferSize int, dropCounter *atomic.Int64) *pubsubState {
	if bufferSize <= 0 {
		bufferSize = 256
	}
	return &pubsubState{
		router:      r,
		bufferSize:  bufferSize,
		dropCounter: dropCounter,
		subscribers: make(map[subscriberKey]*pubsubSubscriber),
	}
}

// SetPubSubRouter wires a pub/sub router into this server. Call once
// at startup before Listen. Without it, the three pub/sub opcodes
// surface StatusInvalidRequest so v12 clients get a clear signal
// rather than a protocol hang.
func (s *Server) SetPubSubRouter(r *pubsub.Router, bufferSize int, dropCounter *atomic.Int64) {
	s.pubsub = newPubSubState(r, bufferSize, dropCounter)
}

// SetSessionStore wires the session.Store the server uses to promote
// pub/sub subscriptions to QoS 1. Nil leaves QoS 1 unsupported;
// Subscribe with SessionID surfaces StatusInvalidRequest.
func (s *Server) SetSessionStore(store *session.Store) {
	if s.pubsub != nil {
		s.pubsub.sessions = store
	}
}

// releaseConnPubSub removes every ephemeral (QoS 0) subscription
// owned by connID. QoS 1 subscriptions, keyed by sessionID instead
// of connID, are preserved so a reconnecting client can resume them.
// Called from serveConn's exit defer.
//
// Also releases the sessions this conn held open in the session
// store so expiry windows arm against the right "last-seen" instant.
func (s *Server) releaseConnPubSub(connID uint64) {
	if s.pubsub == nil {
		return
	}
	s.pubsub.mu.Lock()
	// Collect ephemeral entries to remove + sessions to release.
	toRemove := make([]*pubsubSubscriber, 0)
	sessionsToRelease := make(map[string]struct{})
	for k, sub := range s.pubsub.subscribers {
		switch {
		case k.sessionID == "" && k.connID == connID:
			toRemove = append(toRemove, sub)
			delete(s.pubsub.subscribers, k)
		case k.sessionID != "" && sub.connID == connID:
			// Durable subscriber whose current owning conn is
			// dying: mark detached but keep the entry.
			sub.mu.Lock()
			sub.connID = 0
			sub.mu.Unlock()
			sessionsToRelease[k.sessionID] = struct{}{}
		}
	}
	store := s.pubsub.sessions
	s.pubsub.mu.Unlock()
	for _, sub := range toRemove {
		_ = s.pubsub.router.Unsubscribe(sub.sub)
	}
	if store != nil {
		for sessionID := range sessionsToRelease {
			_ = store.Release(sessionID)
		}
	}
}

// handlePubSubPublish routes OpPubSubPublish.
func (s *Server) handlePubSubPublish(reqID uint32, body []byte, w io.Writer) error {
	if s.pubsub == nil {
		return proto.WriteErrorResponse(w, proto.OpPubSubPublish, reqID, proto.StatusInvalidRequest,
			"pub/sub not configured on this broker")
	}
	req, err := proto.DecodePubSubPublishRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpPubSubPublish, reqID, proto.StatusInvalidRequest, err.Error())
	}
	var delivered int
	if req.Retain {
		delivered, err = s.pubsub.router.PublishRetained(req.Topic, req.Payload)
	} else {
		delivered, err = s.pubsub.router.Publish(req.Topic, req.Payload)
	}
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpPubSubPublish, reqID, proto.StatusInvalidRequest, err.Error())
	}
	resp := proto.PubSubPublishResponse{Delivered: int32(delivered)}
	return proto.WriteResponse(w, proto.OpPubSubPublish, reqID, proto.StatusOK, resp.Encode())
}

// handlePubSubSubscribe implements the long-poll Subscribe: on first
// call with a given key, register with the router and buffer
// matching messages. Subsequent calls with the same key drain the
// buffer and block up to MaxWaitMs for new messages. Response
// carries every message accumulated during the window.
//
// SessionID selects the delivery tier:
//   - "" (empty): QoS 0, ephemeral. Keyed by (connID, SubscriptionID).
//     Removed on conn close.
//   - non-empty: QoS 1, session-promoted durable buffer. Keyed by
//     (sessionID, SubscriptionID). Survives disconnect; reconnect
//     with the same key resumes. Requires SetSessionStore to have
//     been called at broker startup.
func (s *Server) handlePubSubSubscribe(reqID uint32, body []byte, w io.Writer, connID uint64) error {
	if s.pubsub == nil {
		return proto.WriteErrorResponse(w, proto.OpPubSubSubscribe, reqID, proto.StatusInvalidRequest,
			"pub/sub not configured on this broker")
	}
	req, err := proto.DecodePubSubSubscribeRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpPubSubSubscribe, reqID, proto.StatusInvalidRequest, err.Error())
	}
	// Reject QoS 1 subscribes when the session store is not wired.
	if req.SessionID != "" && s.pubsub.sessions == nil {
		return proto.WriteErrorResponse(w, proto.OpPubSubSubscribe, reqID, proto.StatusInvalidRequest,
			"pub/sub QoS 1 (SessionID) not configured on this broker")
	}
	// Acquire the session so its expiry window arms on disconnect.
	// Default expiry is a conservative 1h for slice 3; a dedicated
	// OpSessionConnect opcode in slice 6 will let clients declare it.
	if req.SessionID != "" {
		if _, err := s.pubsub.sessions.Acquire(req.SessionID, defaultPubSubSessionExpiry); err != nil {
			return proto.WriteErrorResponse(w, proto.OpPubSubSubscribe, reqID, proto.StatusInvalidRequest, err.Error())
		}
	}
	key := subscriberKey{id: req.SubscriptionID, sessionID: req.SessionID}
	if req.SessionID == "" {
		key.connID = connID
	}
	s.pubsub.mu.Lock()
	sub, exists := s.pubsub.subscribers[key]
	if !exists {
		sub = &pubsubSubscriber{
			filter: req.Filter,
			cap:    s.pubsub.bufferSize,
			connID: connID,
			signal: make(chan struct{}, 1),
		}
		dropCounter := s.pubsub.dropCounter
		handler := func(topic string, payload []byte, _ pubsub.PublishMeta) {
			sub.mu.Lock()
			if len(sub.buf) >= sub.cap {
				sub.dropped++
				sub.mu.Unlock()
				if dropCounter != nil {
					dropCounter.Add(1)
				}
				return
			}
			sub.buf = append(sub.buf, proto.PubSubMessage{
				Topic:   topic,
				Payload: append([]byte(nil), payload...),
			})
			sub.mu.Unlock()
			select {
			case sub.signal <- struct{}{}:
			default:
			}
		}
		rsub, err := s.pubsub.router.Subscribe(req.Filter, handler)
		if err != nil {
			s.pubsub.mu.Unlock()
			return proto.WriteErrorResponse(w, proto.OpPubSubSubscribe, reqID, proto.StatusInvalidRequest, err.Error())
		}
		sub.sub = rsub
		s.pubsub.subscribers[key] = sub
	} else if sub.filter != req.Filter {
		s.pubsub.mu.Unlock()
		return proto.WriteErrorResponse(w, proto.OpPubSubSubscribe, reqID, proto.StatusInvalidRequest,
			fmt.Sprintf("subscription id %d already registered with filter %q", req.SubscriptionID, sub.filter))
	} else {
		// Reattach a resumed QoS 1 subscription to the new conn so
		// releaseConnPubSub can mark it detached on disconnect.
		sub.mu.Lock()
		sub.connID = connID
		sub.mu.Unlock()
	}
	s.pubsub.mu.Unlock()

	messages := drainSubscriber(sub)
	if len(messages) == 0 && req.MaxWaitMs > 0 {
		timer := time.NewTimer(time.Duration(req.MaxWaitMs) * time.Millisecond)
		select {
		case <-sub.signal:
			timer.Stop()
		case <-timer.C:
		case <-s.ctx.Done():
			timer.Stop()
		}
		messages = drainSubscriber(sub)
	}

	resp := proto.PubSubSubscribeResponse{Messages: messages}
	return proto.WriteResponse(w, proto.OpPubSubSubscribe, reqID, proto.StatusOK, resp.Encode())
}

// drainSubscriber swaps out the subscriber's buffer under its own
// lock and returns the drained slice.
func drainSubscriber(sub *pubsubSubscriber) []proto.PubSubMessage {
	sub.mu.Lock()
	defer sub.mu.Unlock()
	if len(sub.buf) == 0 {
		return nil
	}
	out := sub.buf
	sub.buf = nil
	return out
}

// handlePubSubTree routes OpPubSubTree — operator-facing snapshot
// of every active filter + the broker-global drop counter. Called
// by `holocronctl pubsub tree`.
func (s *Server) handlePubSubTree(reqID uint32, w io.Writer) error {
	if s.pubsub == nil {
		return proto.WriteErrorResponse(w, proto.OpPubSubTree, reqID, proto.StatusInvalidRequest,
			"pub/sub not configured on this broker")
	}
	subs := s.pubsub.router.Subscriptions()
	filters := make([]proto.PubSubFilterInfo, len(subs))
	for i, info := range subs {
		filters[i] = proto.PubSubFilterInfo{Filter: info.Filter, Count: int32(info.Count)}
	}
	var dropped int64
	if s.pubsub.dropCounter != nil {
		dropped = s.pubsub.dropCounter.Load()
	}
	resp := proto.PubSubTreeResponse{Filters: filters, DroppedTotal: dropped}
	return proto.WriteResponse(w, proto.OpPubSubTree, reqID, proto.StatusOK, resp.Encode())
}

// handlePubSubUnsubscribe routes OpPubSubUnsubscribe.
func (s *Server) handlePubSubUnsubscribe(reqID uint32, body []byte, w io.Writer, connID uint64) error {
	if s.pubsub == nil {
		return proto.WriteErrorResponse(w, proto.OpPubSubUnsubscribe, reqID, proto.StatusInvalidRequest,
			"pub/sub not configured on this broker")
	}
	req, err := proto.DecodePubSubUnsubscribeRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpPubSubUnsubscribe, reqID, proto.StatusInvalidRequest, err.Error())
	}
	key := subscriberKey{id: req.SubscriptionID, sessionID: req.SessionID}
	if req.SessionID == "" {
		key.connID = connID
	}
	s.pubsub.mu.Lock()
	sub, ok := s.pubsub.subscribers[key]
	if ok {
		delete(s.pubsub.subscribers, key)
	}
	s.pubsub.mu.Unlock()
	if ok {
		if err := s.pubsub.router.Unsubscribe(sub.sub); err != nil {
			return proto.WriteErrorResponse(w, proto.OpPubSubUnsubscribe, reqID, proto.StatusInternal, err.Error())
		}
	}
	return proto.WriteResponse(w, proto.OpPubSubUnsubscribe, reqID, proto.StatusOK,
		proto.PubSubUnsubscribeResponse{}.Encode())
}
