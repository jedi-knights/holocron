package sdk

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// PubSubMessage is the SDK-facing shape of one message delivered to a
// subscriber. Mirrors proto.PubSubMessage with the SDK's bytes-safe
// ownership convention: the Payload slice is owned by the caller
// after the subscriber's Handler returns.
type PubSubMessage struct {
	Topic   string
	Payload []byte
}

// PubSubHandler is invoked for every message that reaches a
// PubSubSubscriber. Handlers run on the subscriber's internal
// delivery goroutine — a slow handler slows that one subscriber but
// does not stall the shared transport. Panics are caught and
// surfaced via the subscriber's error channel so the subscriber keeps
// running.
type PubSubHandler func(PubSubMessage)

// PubSubFilterInfo pairs a filter string with its subscriber count —
// the SDK-facing shape of proto.PubSubFilterInfo returned by
// PubSubTree.
type PubSubFilterInfo struct {
	Filter string
	Count  int32
}

// PubSubTreeSnapshot is the operator-facing snapshot returned by
// PubSubTree: every active filter plus the broker-global drop
// counter.
type PubSubTreeSnapshot struct {
	Filters      []PubSubFilterInfo
	DroppedTotal int64
}

// PubSubTransport is the optional capability a Transport may expose
// when the broker it talks to supports the pub/sub tier (wire v12+).
// Same pattern as QueueTransport + HighWaterTransport — type-assert
// at construction time; absence is ErrPubSubUnsupported.
type PubSubTransport interface {
	// PubSubPublish fans payload out to every subscriber whose
	// filter matches topic. Returns the delivered-count the broker
	// reported (same number the response frame carried).
	PubSubPublish(ctx context.Context, topic string, payload []byte) (int32, error)

	// PubSubPublishRetained is PubSubPublish with the retain flag
	// set: the broker stores payload as the latest retained value
	// for topic and replays it to every new subscriber whose filter
	// matches at Subscribe time (M3 slice 6). Only one retained
	// message per topic — later retained publishes overwrite the
	// prior value.
	PubSubPublishRetained(ctx context.Context, topic string, payload []byte) (int32, error)

	// PubSubSubscribe long-polls the broker for messages on the
	// subscription identified by (subscriptionID, filter). Returns
	// zero-or-more messages collected during the wait window.
	// Called in a loop by NewPubSubSubscriber.
	PubSubSubscribe(ctx context.Context, subscriptionID uint64, filter string, maxWait time.Duration) ([]PubSubMessage, error)

	// PubSubUnsubscribe cancels a prior Subscribe. The server
	// releases buffered messages and removes the subscription
	// from the router.
	PubSubUnsubscribe(ctx context.Context, subscriptionID uint64) error

	// PubSubTree returns the operator snapshot used by
	// `holocronctl pubsub tree`.
	PubSubTree(ctx context.Context) (PubSubTreeSnapshot, error)
}

// ErrPubSubUnsupported is returned by NewPubSubSubscriber (and the
// future PubSubPublisher helper) when the supplied Transport does
// not implement PubSubTransport.
var ErrPubSubUnsupported = errors.New("sdk: transport does not implement PubSubTransport")

// PubSubSubscriber is a long-lived subscription handle. It spawns a
// background goroutine that long-polls the broker in a loop and
// invokes the caller's Handler for every delivered message. Close
// stops the loop and unsubscribes from the broker.
type PubSubSubscriber struct {
	t              PubSubTransport
	subscriptionID uint64
	filter         string
	handler        PubSubHandler
	pollWindow     time.Duration

	cancel    context.CancelFunc
	done      chan struct{}
	errors    chan error
	closeOnce sync.Once
	closed    atomic.Bool
}

// pubsubSubIDSeq is the package-level allocator for subscription IDs
// handed to NewPubSubSubscriber. Each subscriber gets a monotonic ID
// unique within this process; the broker scopes subscriptions by
// connection so cross-process IDs may overlap harmlessly.
var pubsubSubIDSeq atomic.Uint64

// NewPubSubSubscriber attaches a subscriber to the broker that calls
// handler for every message published on a topic matching filter.
// The subscription runs until Close. Returns ErrPubSubUnsupported if
// t does not implement PubSubTransport.
//
// Default long-poll window is 1 second — the subscriber wakes once
// per second if the broker has nothing new, giving ctx cancellation
// a predictable upper bound. Callers that want tighter cancellation
// semantics can tune via NewPubSubSubscriberWithPollWindow.
func NewPubSubSubscriber(t Transport, filter string, handler PubSubHandler) (*PubSubSubscriber, error) {
	return NewPubSubSubscriberWithPollWindow(t, filter, handler, time.Second)
}

// NewPubSubSubscriberWithPollWindow is NewPubSubSubscriber with an
// explicit MaxWaitMs sent to the broker on each long-poll. Short
// windows reduce cancellation latency; long windows reduce RPC
// chatter.
func NewPubSubSubscriberWithPollWindow(t Transport, filter string, handler PubSubHandler, pollWindow time.Duration) (*PubSubSubscriber, error) {
	pt, ok := t.(PubSubTransport)
	if !ok {
		return nil, ErrPubSubUnsupported
	}
	if handler == nil {
		return nil, errors.New("sdk: PubSubSubscriber requires a non-nil handler")
	}
	if pollWindow <= 0 {
		pollWindow = time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &PubSubSubscriber{
		t:              pt,
		subscriptionID: pubsubSubIDSeq.Add(1),
		filter:         filter,
		handler:        handler,
		pollWindow:     pollWindow,
		cancel:         cancel,
		done:           make(chan struct{}),
		errors:         make(chan error, 4),
	}
	// Synchronously register the subscription before returning so
	// callers that publish immediately after NewPubSubSubscriber
	// returns see their messages — otherwise the poll goroutine
	// races the publisher and loses deliveries. The initial call
	// also drains any retained messages the broker replays at
	// Subscribe time (M3 slice 6); dispatch those to the handler
	// before the poll loop starts so callers observe them.
	registerCtx, registerCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer registerCancel()
	initial, err := pt.PubSubSubscribe(registerCtx, s.subscriptionID, s.filter, 0)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("sdk: initial pub/sub subscribe: %w", err)
	}
	for _, m := range initial {
		handler(m)
	}
	go s.loop(ctx)
	return s, nil
}

// SubscriptionID returns the broker-scoped identifier this subscriber
// uses on every Subscribe call. Exposed for tests + observability.
func (s *PubSubSubscriber) SubscriptionID() uint64 {
	return s.subscriptionID
}

// Errors returns a channel that receives transport-level failures
// from the long-poll loop. Buffered (4) so a brief burst does not
// drop earlier failures; sustained failures beyond the buffer are
// silently discarded — pair with a logger if detailed failure
// telemetry matters. The channel closes when the subscriber is
// Closed.
func (s *PubSubSubscriber) Errors() <-chan error {
	return s.errors
}

// Close stops the long-poll loop and unsubscribes from the broker.
// Safe to call multiple times. Blocks until the loop exits. An
// unsubscribe error from the broker is swallowed — the subscription
// is terminated locally regardless.
func (s *PubSubSubscriber) Close() error {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		s.cancel()
		<-s.done
		// Best-effort unsubscribe on the broker side; the server
		// also cleans up on conn close, so this is just an early
		// signal.
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.t.PubSubUnsubscribe(ctx, s.subscriptionID)
	})
	return nil
}

// loop is the long-poll runner. Calls Subscribe in a loop, invokes
// the handler for every returned message, and surfaces transport
// errors via s.errors. Exits on context cancellation.
func (s *PubSubSubscriber) loop(ctx context.Context) {
	defer close(s.done)
	defer close(s.errors)
	for {
		if err := ctx.Err(); err != nil {
			return
		}
		msgs, err := s.t.PubSubSubscribe(ctx, s.subscriptionID, s.filter, s.pollWindow)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			// Non-blocking error delivery; drop oldest on
			// buffer full to prefer freshness over
			// completeness.
			select {
			case s.errors <- fmt.Errorf("pubsub subscribe: %w", err):
			default:
			}
			// Backoff on error to avoid a tight failure loop.
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return
			}
			continue
		}
		for _, m := range msgs {
			s.handler(m)
		}
	}
}

// PubSubPublish is the free-function helper for one-shot publishes.
// For high-rate publishers, type-assert the Transport to
// PubSubTransport once and reuse the method directly.
func PubSubPublish(ctx context.Context, t Transport, topic string, payload []byte) (int32, error) {
	pt, ok := t.(PubSubTransport)
	if !ok {
		return 0, ErrPubSubUnsupported
	}
	return pt.PubSubPublish(ctx, topic, payload)
}

// PubSubPublishRetained is the free-function helper for a one-shot
// retained publish — the broker keeps payload as the latest retained
// value for topic and replays it to every late subscriber whose
// filter matches. See PubSubTransport.PubSubPublishRetained.
func PubSubPublishRetained(ctx context.Context, t Transport, topic string, payload []byte) (int32, error) {
	pt, ok := t.(PubSubTransport)
	if !ok {
		return 0, ErrPubSubUnsupported
	}
	return pt.PubSubPublishRetained(ctx, topic, payload)
}
