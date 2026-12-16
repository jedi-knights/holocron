package net

import (
	"context"
	"fmt"

	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// wireBindingKind maps the SDK kind onto the wire discriminator.
// An unrecognised value is a caller error rather than a silent
// default to direct.
func wireBindingKind(k sdk.BindingKind) (proto.BindingKind, error) {
	switch k {
	case sdk.BindingDirect:
		return proto.BindingKindDirect, nil
	case sdk.BindingTopic:
		return proto.BindingKindTopic, nil
	default:
		return 0, fmt.Errorf("net: unknown binding kind %d", uint8(k))
	}
}

// QueueBind routes pub/sub publishes matching pattern into queue
// (ADR-0008).
func (t *Transport) QueueBind(ctx context.Context, queue, pattern string, kind sdk.BindingKind) error {
	k, err := wireBindingKind(kind)
	if err != nil {
		return err
	}
	_, err = t.do(ctx, proto.OpQueueBind, proto.QueueBindRequest{
		Queue:   queue,
		Pattern: pattern,
		Kind:    k,
	}.Encode())
	return err
}

// QueueUnbind detaches a (queue, pattern) binding.
func (t *Transport) QueueUnbind(ctx context.Context, queue, pattern string) error {
	_, err := t.do(ctx, proto.OpQueueUnbind, proto.QueueUnbindRequest{
		Queue:   queue,
		Pattern: pattern,
	}.Encode())
	return err
}

// QueueBindings returns every active binding, sorted by (queue,
// pattern).
func (t *Transport) QueueBindings(ctx context.Context) ([]sdk.BindingInfo, error) {
	body, err := t.do(ctx, proto.OpQueueBindings, proto.QueueBindingsRequest{}.Encode())
	if err != nil {
		return nil, err
	}
	resp, err := proto.DecodeQueueBindingsResponse(body)
	if err != nil {
		return nil, fmt.Errorf("net: decode bindings response: %w", err)
	}
	out := make([]sdk.BindingInfo, 0, len(resp.Bindings))
	for _, bi := range resp.Bindings {
		kind := sdk.BindingDirect
		if bi.Kind == proto.BindingKindTopic {
			kind = sdk.BindingTopic
		}
		out = append(out, sdk.BindingInfo{Queue: bi.Queue, Pattern: bi.Pattern, Kind: kind})
	}
	return out, nil
}

// Compile-time assertion that Transport satisfies the binding surface.
var _ sdk.BindingTransport = (*Transport)(nil)
