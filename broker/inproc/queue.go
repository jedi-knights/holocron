package inproc

import (
	"context"
	"errors"

	brokerqueue "github.com/jedi-knights/holocron/broker/internal/queue"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// queueManager is the optional queue overlay this Transport serves.
// Set via SetQueueManager — a nil manager causes every QueueX method
// to return ErrQueueUnsupported so the SDK can detect it the same way
// a wire transport would detect an older broker.
//
// Not goroutine-safe with concurrent SetQueueManager; call once at
// setup before any traffic.

// SetQueueManager wires m into this Transport so the sdk.QueueTransport
// methods route to it. A nil manager disables queue support; the
// methods surface ErrQueueUnsupported (via the SDK-level type
// assertion) only when the Transport itself doesn't satisfy
// QueueTransport — here it always does, so a nil manager produces a
// per-call error instead.
func (t *Transport) SetQueueManager(m *brokerqueue.Manager) {
	t.queues = m
}

// errQueueManagerUnset is the per-call error when the Transport has
// no queue manager configured. Distinct from the SDK's
// ErrQueueUnsupported which is a type-assertion signal.
var errQueueManagerUnset = errors.New("inproc: queue manager not configured; call SetQueueManager")

// QueueCreate forwards to the Manager. Translates ErrQueueExists to
// the SDK-level sentinel so idempotent create-or-use flows work.
func (t *Transport) QueueCreate(_ context.Context, opts sdk.QueueCreateOptions) error {
	if t.queues == nil {
		return errQueueManagerUnset
	}
	var qopts []brokerqueue.QueueOption
	if opts.VisibilityTimeout > 0 {
		qopts = append(qopts, brokerqueue.WithVisibilityTimeout(opts.VisibilityTimeout))
	}
	if opts.MaxDeliveryCount > 0 {
		qopts = append(qopts, brokerqueue.WithMaxDeliveryCount(opts.MaxDeliveryCount))
	}
	if opts.DeadLetterQueue != "" {
		qopts = append(qopts, brokerqueue.WithDeadLetterQueue(opts.DeadLetterQueue))
	}
	if err := t.queues.CreateQueue(opts.Name, qopts...); err != nil {
		if errors.Is(err, brokerqueue.ErrQueueExists) {
			return sdk.ErrQueueExists
		}
		return err
	}
	return nil
}

// QueuePublish appends r to the named queue. WithDelay maps onto the
// Manager's own delay option, so the in-process path honours deferred
// visibility exactly as the network path does.
func (t *Transport) QueuePublish(ctx context.Context, queue string, r proto.Record, opts ...sdk.PublishOption) error {
	if t.queues == nil {
		return errQueueManagerUnset
	}
	o := sdk.ResolvePublishOptions(opts...)
	var popts []brokerqueue.PublishOption
	if o.Delay != 0 {
		popts = append(popts, brokerqueue.WithDelay(o.Delay))
	}
	if o.MessageGroup != "" {
		popts = append(popts, brokerqueue.WithMessageGroup(o.MessageGroup))
	}
	return t.queues.Publish(ctx, queue, sdk.StampPublishOptions(r, o), popts...)
}

// QueueConsume takes one pending message. Returns (nil, nil) when the
// queue exists but is empty; propagates ErrQueueNotFound otherwise.
func (t *Transport) QueueConsume(ctx context.Context, queue, consumer string) (*sdk.QueueDelivery, error) {
	if t.queues == nil {
		return nil, errQueueManagerUnset
	}
	d, err := t.queues.Consume(ctx, queue, consumer)
	if err != nil {
		return nil, err
	}
	if d == nil {
		return nil, nil
	}
	return &sdk.QueueDelivery{
		ID:            uint64(d.ID),
		Queue:         d.Queue,
		Record:        d.Record,
		DeliveryCount: d.DeliveryCount,
		DeadlineAt:    d.DeadlineAt,
		MessageGroup:  d.MessageGroup,
	}, nil
}

// QueueAck finalises a delivery.
func (t *Transport) QueueAck(ctx context.Context, deliveryID uint64) error {
	if t.queues == nil {
		return errQueueManagerUnset
	}
	return t.queues.Ack(ctx, brokerqueue.DeliveryID(deliveryID))
}

// QueueNack returns a delivery for redelivery (or DLQ routing on cap).
func (t *Transport) QueueNack(ctx context.Context, deliveryID uint64) error {
	if t.queues == nil {
		return errQueueManagerUnset
	}
	return t.queues.Nack(ctx, brokerqueue.DeliveryID(deliveryID))
}

// QueueFlow arms AMQP-style link credit for one (queue, consumer).
// See sdk.QueueTransport.QueueFlow.
func (t *Transport) QueueFlow(_ context.Context, queue, consumer string, credit uint32) error {
	if t.queues == nil {
		return errQueueManagerUnset
	}
	return t.queues.SetCredit(queue, consumer, credit)
}

// Compile-time check that *Transport satisfies sdk.QueueTransport.
var _ sdk.QueueTransport = (*Transport)(nil)
