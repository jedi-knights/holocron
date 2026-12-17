package net

import (
	"context"
	"errors"
	"time"

	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// QueueCreate registers a new queue on the broker.
func (t *Transport) QueueCreate(ctx context.Context, opts sdk.QueueCreateOptions) error {
	req := proto.QueueCreateRequest{
		Name:                opts.Name,
		VisibilityTimeoutMs: uint32(opts.VisibilityTimeout.Milliseconds()),
		MaxDeliveryCount:    opts.MaxDeliveryCount,
		DeadLetterQueue:     opts.DeadLetterQueue,
	}
	_, err := t.do(ctx, proto.OpQueueCreate, req.Encode())
	if err != nil && proto.IsStatus(err, proto.StatusTopicExists) {
		return sdk.ErrQueueExists
	}
	return err
}

// QueuePublish appends r to the named queue.
func (t *Transport) QueuePublish(ctx context.Context, queue string, r proto.Record, opts ...sdk.PublishOption) error {
	o := sdk.ResolvePublishOptions(opts...)
	_, err := t.do(ctx, proto.OpQueuePublish, proto.QueuePublishRequest{
		Queue:   queue,
		Record:  sdk.StampPublishOptions(r, o),
		DelayMs: o.Delay.Milliseconds(),
	}.Encode())
	return err
}

// QueueConsume takes one pending message off the named queue. Returns
// (nil, nil) when the queue exists but is empty — same contract as
// broker/internal/queue.Manager.Consume.
func (t *Transport) QueueConsume(ctx context.Context, queue, consumer string) (*sdk.QueueDelivery, error) {
	body, err := t.do(ctx, proto.OpQueueConsume, proto.QueueConsumeRequest{Queue: queue, Consumer: consumer}.Encode())
	if err != nil {
		return nil, err
	}
	resp, err := proto.DecodeQueueConsumeResponse(body)
	if err != nil {
		return nil, err
	}
	if !resp.HasMessage {
		return nil, nil
	}
	var deadline time.Time
	if resp.DeadlineAtUnixNanos != 0 {
		deadline = time.Unix(0, resp.DeadlineAtUnixNanos)
	}
	return &sdk.QueueDelivery{
		ID:            resp.DeliveryID,
		Queue:         queue,
		Record:        resp.Record,
		DeliveryCount: resp.DeliveryCount,
		DeadlineAt:    deadline,
		MessageGroup:  resp.MessageGroup,
	}, nil
}

// QueueAck finalises a delivery.
func (t *Transport) QueueAck(ctx context.Context, deliveryID uint64) error {
	_, err := t.do(ctx, proto.OpQueueAck, proto.QueueAckRequest{DeliveryID: deliveryID}.Encode())
	return err
}

// QueueNack returns a delivery for redelivery (or DLQ routing on cap).
func (t *Transport) QueueNack(ctx context.Context, deliveryID uint64) error {
	_, err := t.do(ctx, proto.OpQueueNack, proto.QueueNackRequest{DeliveryID: deliveryID}.Encode())
	return err
}

// QueueFlow arms AMQP-style link credit for one (queue, consumer).
// See sdk.QueueTransport.QueueFlow.
func (t *Transport) QueueFlow(ctx context.Context, queue, consumer string, credit uint32) error {
	_, err := t.do(ctx, proto.OpQueueFlow, proto.QueueFlowRequest{Queue: queue, Consumer: consumer, Credit: credit}.Encode())
	return err
}

// Compile-time check that *Transport satisfies sdk.QueueTransport.
var _ sdk.QueueTransport = (*Transport)(nil)

// _ silences the unused-import check on time when QueueConsume's
// DeadlineAt branch is disabled by inlining.
var _ = time.Time{}
var _ = errors.New
