package server

import (
	"context"
	"errors"
	"io"
	"time"

	brokerqueue "github.com/jedi-knights/holocron/broker/internal/queue"
	"github.com/jedi-knights/holocron/proto"
)

// handleQueueCreate routes OpQueueCreate (v12) to the configured
// queue.Manager. The server surfaces StatusInvalidRequest when no
// manager is wired — a v12 client gets a clear "feature not
// configured" signal rather than a protocol hang.
func (s *Server) handleQueueCreate(reqID uint32, body []byte, w io.Writer) error {
	if s.queues == nil {
		return proto.WriteErrorResponse(w, proto.OpQueueCreate, reqID, proto.StatusInvalidRequest,
			"queue manager not configured on this broker")
	}
	req, err := proto.DecodeQueueCreateRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueCreate, reqID, proto.StatusInvalidRequest, err.Error())
	}
	var opts []brokerqueue.QueueOption
	if req.VisibilityTimeoutMs > 0 {
		opts = append(opts, brokerqueue.WithVisibilityTimeout(time.Duration(req.VisibilityTimeoutMs)*time.Millisecond))
	}
	if req.MaxDeliveryCount > 0 {
		opts = append(opts, brokerqueue.WithMaxDeliveryCount(req.MaxDeliveryCount))
	}
	if req.DeadLetterQueue != "" {
		opts = append(opts, brokerqueue.WithDeadLetterQueue(req.DeadLetterQueue))
	}
	if err := s.queues.CreateQueue(req.Name, opts...); err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueCreate, reqID, classifyQueueError(err), err.Error())
	}
	return proto.WriteResponse(w, proto.OpQueueCreate, reqID, proto.StatusOK, proto.QueueCreateResponse{}.Encode())
}

// handleQueueConsume routes OpQueueConsume (v12). An empty-queue
// response is distinguished from a missing-queue error via the
// HasMessage sentinel inside the response body — the response frame
// itself always carries StatusOK when the queue exists.
func (s *Server) handleQueueConsume(reqID uint32, body []byte, w io.Writer) error {
	if s.queues == nil {
		return proto.WriteErrorResponse(w, proto.OpQueueConsume, reqID, proto.StatusInvalidRequest,
			"queue manager not configured on this broker")
	}
	req, err := proto.DecodeQueueConsumeRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueConsume, reqID, proto.StatusInvalidRequest, err.Error())
	}
	d, err := s.queues.Consume(context.Background(), req.Queue, req.Consumer)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueConsume, reqID, classifyQueueError(err), err.Error())
	}
	resp := proto.QueueConsumeResponse{}
	if d == nil {
		resp.HasMessage = false
	} else {
		resp.HasMessage = true
		resp.DeliveryID = uint64(d.ID)
		resp.DeliveryCount = d.DeliveryCount
		if !d.DeadlineAt.IsZero() {
			resp.DeadlineAtUnixNanos = d.DeadlineAt.UnixNano()
		}
		resp.Record = d.Record
		resp.MessageGroup = d.MessageGroup
	}
	return proto.WriteResponse(w, proto.OpQueueConsume, reqID, proto.StatusOK, resp.Encode())
}

// handleQueueAck routes OpQueueAck (v12).
func (s *Server) handleQueueAck(reqID uint32, body []byte, w io.Writer) error {
	if s.queues == nil {
		return proto.WriteErrorResponse(w, proto.OpQueueAck, reqID, proto.StatusInvalidRequest,
			"queue manager not configured on this broker")
	}
	req, err := proto.DecodeQueueAckRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueAck, reqID, proto.StatusInvalidRequest, err.Error())
	}
	if err := s.queues.Ack(context.Background(), brokerqueue.DeliveryID(req.DeliveryID)); err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueAck, reqID, classifyQueueError(err), err.Error())
	}
	return proto.WriteResponse(w, proto.OpQueueAck, reqID, proto.StatusOK, proto.QueueAckResponse{}.Encode())
}

// handleQueueNack routes OpQueueNack (v12).
func (s *Server) handleQueueNack(reqID uint32, body []byte, w io.Writer) error {
	if s.queues == nil {
		return proto.WriteErrorResponse(w, proto.OpQueueNack, reqID, proto.StatusInvalidRequest,
			"queue manager not configured on this broker")
	}
	req, err := proto.DecodeQueueNackRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueNack, reqID, proto.StatusInvalidRequest, err.Error())
	}
	if err := s.queues.Nack(context.Background(), brokerqueue.DeliveryID(req.DeliveryID)); err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueNack, reqID, classifyQueueError(err), err.Error())
	}
	return proto.WriteResponse(w, proto.OpQueueNack, reqID, proto.StatusOK, proto.QueueNackResponse{}.Encode())
}

// classifyQueueError maps a queue.Manager error onto the wire-level
// Status byte. Unknown errors map to StatusInvalidRequest so the
// client sees the server's error text verbatim rather than a bare
// internal-error status.
func classifyQueueError(err error) proto.Status {
	switch {
	case errors.Is(err, brokerqueue.ErrQueueNotFound):
		return proto.StatusUnknownTopic
	case errors.Is(err, brokerqueue.ErrQueueExists):
		return proto.StatusTopicExists
	case errors.Is(err, brokerqueue.ErrDeliveryNotFound):
		return proto.StatusInvalidRequest
	case errors.Is(err, brokerqueue.ErrInvalidQueueName),
		errors.Is(err, brokerqueue.ErrInvalidMaxDeliveryCount),
		errors.Is(err, brokerqueue.ErrInvalidDelay),
		errors.Is(err, brokerqueue.ErrDeadLetterQueueNotFound):
		return proto.StatusInvalidRequest
	default:
		return proto.StatusInternal
	}
}

// handleQueueFlow routes OpQueueFlow (v12, M3 slice 4). Arms an
// AMQP-style credit cap for one (queue, consumer) pair. Pre-slice-4
// consumers never send this opcode and continue to see unbounded
// inflight.
func (s *Server) handleQueueFlow(reqID uint32, body []byte, w io.Writer) error {
	if s.queues == nil {
		return proto.WriteErrorResponse(w, proto.OpQueueFlow, reqID, proto.StatusInvalidRequest,
			"queue manager not configured on this broker")
	}
	req, err := proto.DecodeQueueFlowRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueFlow, reqID, proto.StatusInvalidRequest, err.Error())
	}
	if err := s.queues.SetCredit(req.Queue, req.Consumer, req.Credit); err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueFlow, reqID, classifyQueueError(err), err.Error())
	}
	return proto.WriteResponse(w, proto.OpQueueFlow, reqID, proto.StatusOK, proto.QueueFlowResponse{}.Encode())
}

// handleQueuePublish routes OpQueuePublish (v12).
func (s *Server) handleQueuePublish(reqID uint32, body []byte, w io.Writer) error {
	if s.queues == nil {
		return proto.WriteErrorResponse(w, proto.OpQueuePublish, reqID, proto.StatusInvalidRequest,
			"queue manager not configured on this broker")
	}
	req, err := proto.DecodeQueuePublishRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueuePublish, reqID, proto.StatusInvalidRequest, err.Error())
	}
	var opts []brokerqueue.PublishOption
	if req.DelayMs != 0 {
		opts = append(opts, brokerqueue.WithDelay(time.Duration(req.DelayMs)*time.Millisecond))
	}
	if err := s.queues.Publish(context.Background(), req.Queue, req.Record, opts...); err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueuePublish, reqID, classifyQueueError(err), err.Error())
	}
	return proto.WriteResponse(w, proto.OpQueuePublish, reqID, proto.StatusOK, proto.QueuePublishResponse{}.Encode())
}
