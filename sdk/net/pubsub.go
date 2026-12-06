package net

import (
	"context"
	"time"

	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// PubSubPublish implements sdk.PubSubTransport over the native wire.
func (t *Transport) PubSubPublish(ctx context.Context, topic string, payload []byte) (int32, error) {
	return t.publishMaybeRetained(ctx, topic, payload, false)
}

// PubSubPublishRetained is PubSubPublish with the retain flag set
// (M3 slice 6). The broker stores payload as the latest retained
// value for topic and replays it to every new subscriber whose
// filter matches at Subscribe time.
func (t *Transport) PubSubPublishRetained(ctx context.Context, topic string, payload []byte) (int32, error) {
	return t.publishMaybeRetained(ctx, topic, payload, true)
}

func (t *Transport) publishMaybeRetained(ctx context.Context, topic string, payload []byte, retain bool) (int32, error) {
	req := proto.PubSubPublishRequest{Topic: topic, Payload: payload, Retain: retain}
	body, err := t.do(ctx, proto.OpPubSubPublish, req.Encode())
	if err != nil {
		return 0, err
	}
	resp, err := proto.DecodePubSubPublishResponse(body)
	if err != nil {
		return 0, err
	}
	return resp.Delivered, nil
}

// PubSubSubscribe long-polls the broker for messages on the named
// subscription. The caller — sdk.PubSubSubscriber's goroutine — loops
// on this with the chosen pollWindow; empty return is a benign
// timeout, not an error.
func (t *Transport) PubSubSubscribe(ctx context.Context, subscriptionID uint64, filter string, maxWait time.Duration) ([]sdk.PubSubMessage, error) {
	req := proto.PubSubSubscribeRequest{
		SubscriptionID: subscriptionID,
		MaxWaitMs:      uint32(maxWait.Milliseconds()),
		Filter:         filter,
	}
	body, err := t.do(ctx, proto.OpPubSubSubscribe, req.Encode())
	if err != nil {
		return nil, err
	}
	resp, err := proto.DecodePubSubSubscribeResponse(body)
	if err != nil {
		return nil, err
	}
	if len(resp.Messages) == 0 {
		return nil, nil
	}
	out := make([]sdk.PubSubMessage, len(resp.Messages))
	for i, m := range resp.Messages {
		out[i] = sdk.PubSubMessage{Topic: m.Topic, Payload: m.Payload}
	}
	return out, nil
}

// PubSubUnsubscribe cancels a subscription on the broker.
func (t *Transport) PubSubUnsubscribe(ctx context.Context, subscriptionID uint64) error {
	_, err := t.do(ctx, proto.OpPubSubUnsubscribe, proto.PubSubUnsubscribeRequest{SubscriptionID: subscriptionID}.Encode())
	return err
}

// PubSubTree asks the broker for the current filter + drop snapshot.
// Operator-facing introspection used by `holocronctl pubsub tree`.
func (t *Transport) PubSubTree(ctx context.Context) (sdk.PubSubTreeSnapshot, error) {
	body, err := t.do(ctx, proto.OpPubSubTree, proto.PubSubTreeRequest{}.Encode())
	if err != nil {
		return sdk.PubSubTreeSnapshot{}, err
	}
	resp, err := proto.DecodePubSubTreeResponse(body)
	if err != nil {
		return sdk.PubSubTreeSnapshot{}, err
	}
	out := sdk.PubSubTreeSnapshot{
		DroppedTotal: resp.DroppedTotal,
		Filters:      make([]sdk.PubSubFilterInfo, len(resp.Filters)),
	}
	for i, f := range resp.Filters {
		out.Filters[i] = sdk.PubSubFilterInfo{Filter: f.Filter, Count: f.Count}
	}
	return out, nil
}

// Compile-time check that *Transport satisfies sdk.PubSubTransport.
var _ sdk.PubSubTransport = (*Transport)(nil)
