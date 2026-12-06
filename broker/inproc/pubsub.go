package inproc

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/pubsub"
	"github.com/jedi-knights/holocron/sdk"
)

// SetPubSubRouter wires the pub/sub router into this Transport so the
// sdk.PubSubTransport surface becomes functional. Nil disables
// pub/sub via per-call errQueueManagerUnset-style sentinel.
func (t *Transport) SetPubSubRouter(r *pubsub.Router) {
	t.pubsub = r
	t.pubsubSubs = make(map[uint64]*inprocSubscription)
}

// inprocSubscription owns a bounded channel of delivered messages so
// long-poll Subscribe calls can drain without blocking the publish
// goroutine. Mirrors broker/internal/server's pubsubSubscriber at
// smaller cap because inproc callers are in-process and should keep
// up.
type inprocSubscription struct {
	sub    *pubsub.Subscription
	filter string

	mu     sync.Mutex
	buf    []sdk.PubSubMessage
	signal chan struct{}
}

var errPubSubUnset = errors.New("inproc: pubsub router not configured; call SetPubSubRouter")

// PubSubPublish fans payload out via the configured router.
func (t *Transport) PubSubPublish(_ context.Context, topic string, payload []byte) (int32, error) {
	if t.pubsub == nil {
		return 0, errPubSubUnset
	}
	n, err := t.pubsub.Publish(topic, payload)
	if err != nil {
		return 0, err
	}
	return int32(n), nil
}

// PubSubPublishRetained is PubSubPublish with retain semantics
// (M3 slice 6): the broker stores payload as the topic's latest
// retained value and replays it to every late-arriving subscriber
// whose filter matches.
func (t *Transport) PubSubPublishRetained(_ context.Context, topic string, payload []byte) (int32, error) {
	if t.pubsub == nil {
		return 0, errPubSubUnset
	}
	n, err := t.pubsub.PublishRetained(topic, payload)
	if err != nil {
		return 0, err
	}
	return int32(n), nil
}

// PubSubSubscribe mirrors the server-side long-poll shape: first
// call registers a buffered handler; subsequent calls drain and
// optionally wait. SubscriptionID is unique per transport instance;
// in-process callers trusted to pick non-colliding IDs via the SDK's
// pubsubSubIDSeq allocator.
func (t *Transport) PubSubSubscribe(ctx context.Context, subscriptionID uint64, filter string, maxWait time.Duration) ([]sdk.PubSubMessage, error) {
	if t.pubsub == nil {
		return nil, errPubSubUnset
	}
	t.pubsubMu.Lock()
	sub, exists := t.pubsubSubs[subscriptionID]
	if !exists {
		sub = &inprocSubscription{filter: filter, signal: make(chan struct{}, 1)}
		handler := func(topic string, payload []byte, _ pubsub.PublishMeta) {
			sub.mu.Lock()
			sub.buf = append(sub.buf, sdk.PubSubMessage{
				Topic:   topic,
				Payload: append([]byte(nil), payload...),
			})
			sub.mu.Unlock()
			select {
			case sub.signal <- struct{}{}:
			default:
			}
		}
		rsub, err := t.pubsub.Subscribe(filter, handler)
		if err != nil {
			t.pubsubMu.Unlock()
			return nil, err
		}
		sub.sub = rsub
		t.pubsubSubs[subscriptionID] = sub
	} else if sub.filter != filter {
		t.pubsubMu.Unlock()
		return nil, errors.New("inproc: PubSubSubscribe filter changed for existing SubscriptionID")
	}
	t.pubsubMu.Unlock()

	msgs := drainInprocSubscription(sub)
	if len(msgs) == 0 && maxWait > 0 {
		timer := time.NewTimer(maxWait)
		select {
		case <-sub.signal:
			timer.Stop()
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		}
		msgs = drainInprocSubscription(sub)
	}
	return msgs, nil
}

// drainInprocSubscription swaps out the buffer under the lock.
func drainInprocSubscription(sub *inprocSubscription) []sdk.PubSubMessage {
	sub.mu.Lock()
	defer sub.mu.Unlock()
	if len(sub.buf) == 0 {
		return nil
	}
	out := sub.buf
	sub.buf = nil
	return out
}

// PubSubUnsubscribe removes the subscription from the router and
// drops the Transport-local state.
func (t *Transport) PubSubUnsubscribe(_ context.Context, subscriptionID uint64) error {
	if t.pubsub == nil {
		return errPubSubUnset
	}
	t.pubsubMu.Lock()
	sub, ok := t.pubsubSubs[subscriptionID]
	if ok {
		delete(t.pubsubSubs, subscriptionID)
	}
	t.pubsubMu.Unlock()
	if ok {
		return t.pubsub.Unsubscribe(sub.sub)
	}
	return nil
}

// PubSubTree returns the operator snapshot used by `holocronctl
// pubsub tree`. The inproc path does not track drops (that is a
// server concern); returns zero DroppedTotal.
func (t *Transport) PubSubTree(_ context.Context) (sdk.PubSubTreeSnapshot, error) {
	if t.pubsub == nil {
		return sdk.PubSubTreeSnapshot{}, errPubSubUnset
	}
	infos := t.pubsub.Subscriptions()
	out := sdk.PubSubTreeSnapshot{
		Filters: make([]sdk.PubSubFilterInfo, len(infos)),
	}
	for i, info := range infos {
		out.Filters[i] = sdk.PubSubFilterInfo{Filter: info.Filter, Count: int32(info.Count)}
	}
	return out, nil
}

// Compile-time check that *Transport satisfies sdk.PubSubTransport.
var _ sdk.PubSubTransport = (*Transport)(nil)
