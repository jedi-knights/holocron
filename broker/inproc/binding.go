package inproc

import (
	"context"
	"errors"

	"github.com/jedi-knights/holocron/broker/internal/binding"
	"github.com/jedi-knights/holocron/sdk"
)

// SetBindingRegistry wires the queue-binding registry (ADR-0008) into
// this Transport so the sdk.BindingTransport methods route to it. A
// nil registry leaves the methods returning errBindingRegistryUnset.
//
// Not goroutine-safe with concurrent calls; call once at setup before
// any traffic.
func (t *Transport) SetBindingRegistry(r *binding.Registry) {
	t.bindings = r
}

// errBindingRegistryUnset is the per-call error when the Transport has
// no binding registry configured.
var errBindingRegistryUnset = errors.New("inproc: binding registry not configured; call SetBindingRegistry")

// sdkKind converts the SDK's binding kind to the registry's. An
// unrecognised value is a caller error rather than a silent default to
// direct, which would route messages somewhere unasked-for.
func sdkKind(k sdk.BindingKind) (binding.Kind, error) {
	switch k {
	case sdk.BindingDirect:
		return binding.Direct, nil
	case sdk.BindingTopic:
		return binding.Topic, nil
	default:
		return 0, binding.ErrInvalidKind
	}
}

// QueueBind routes pub/sub publishes matching pattern into queue.
func (t *Transport) QueueBind(_ context.Context, queue, pattern string, kind sdk.BindingKind) error {
	if t.bindings == nil {
		return errBindingRegistryUnset
	}
	k, err := sdkKind(kind)
	if err != nil {
		return err
	}
	return t.bindings.Bind(queue, pattern, k)
}

// QueueUnbind detaches a (queue, pattern) binding.
func (t *Transport) QueueUnbind(_ context.Context, queue, pattern string) error {
	if t.bindings == nil {
		return errBindingRegistryUnset
	}
	return t.bindings.Unbind(queue, pattern)
}

// QueueBindings returns every active binding, sorted by (queue,
// pattern).
func (t *Transport) QueueBindings(_ context.Context) ([]sdk.BindingInfo, error) {
	if t.bindings == nil {
		return nil, errBindingRegistryUnset
	}
	infos := t.bindings.Bindings()
	out := make([]sdk.BindingInfo, 0, len(infos))
	for _, bi := range infos {
		kind := sdk.BindingDirect
		if bi.Kind == binding.Topic {
			kind = sdk.BindingTopic
		}
		out = append(out, sdk.BindingInfo{Queue: bi.Queue, Pattern: bi.Pattern, Kind: kind})
	}
	return out, nil
}

// Compile-time assertion that Transport satisfies the binding surface.
var _ sdk.BindingTransport = (*Transport)(nil)
