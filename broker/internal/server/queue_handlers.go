package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/binding"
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

// --- Queue bindings (ADR-0008) ---

// classifyBindingError maps a binding-registry error onto a wire
// status. Reuses existing v1 status codes rather than allocating new
// ones: a binding is a routing-configuration object, and the existing
// unknown/exists/invalid trio already describes every outcome.
func classifyBindingError(err error) proto.Status {
	switch {
	case errors.Is(err, binding.ErrQueueNotFound):
		return proto.StatusUnknownTopic
	case errors.Is(err, binding.ErrBindingExists):
		return proto.StatusTopicExists
	case errors.Is(err, binding.ErrBindingNotFound),
		errors.Is(err, binding.ErrWildcardInDirectBinding),
		errors.Is(err, binding.ErrInvalidKind):
		return proto.StatusInvalidRequest
	default:
		// Filter-syntax failures from the router arrive wrapped and
		// un-sentinelled; they are caller errors, not broker faults.
		return proto.StatusInvalidRequest
	}
}

// bindingKind converts the wire discriminator to the registry's Kind.
// An unrecognised byte is a caller error rather than a silent default
// to `direct`, which would route messages somewhere the caller did
// not ask for.
func bindingKind(k proto.BindingKind) (binding.Kind, error) {
	switch k {
	case proto.BindingKindDirect:
		return binding.Direct, nil
	case proto.BindingKindTopic:
		return binding.Topic, nil
	default:
		return 0, fmt.Errorf("%w: wire byte 0x%02X", binding.ErrInvalidKind, byte(k))
	}
}

// handleQueueBind routes OpQueueBind (v12).
func (s *Server) handleQueueBind(reqID uint32, body []byte, w io.Writer) error {
	if s.bindings == nil {
		return proto.WriteErrorResponse(w, proto.OpQueueBind, reqID, proto.StatusInvalidRequest,
			"queue bindings not configured on this broker (needs both a queue manager and a pub/sub router)")
	}
	req, err := proto.DecodeQueueBindRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueBind, reqID, proto.StatusInvalidRequest, err.Error())
	}
	kind, err := bindingKind(req.Kind)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueBind, reqID, proto.StatusInvalidRequest, err.Error())
	}
	if err := s.bindings.Bind(req.Queue, req.Pattern, kind); err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueBind, reqID, classifyBindingError(err), err.Error())
	}
	return proto.WriteResponse(w, proto.OpQueueBind, reqID, proto.StatusOK, proto.QueueBindResponse{}.Encode())
}

// handleQueueUnbind routes OpQueueUnbind (v12).
func (s *Server) handleQueueUnbind(reqID uint32, body []byte, w io.Writer) error {
	if s.bindings == nil {
		return proto.WriteErrorResponse(w, proto.OpQueueUnbind, reqID, proto.StatusInvalidRequest,
			"queue bindings not configured on this broker")
	}
	req, err := proto.DecodeQueueUnbindRequest(body)
	if err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueUnbind, reqID, proto.StatusInvalidRequest, err.Error())
	}
	if err := s.bindings.Unbind(req.Queue, req.Pattern); err != nil {
		return proto.WriteErrorResponse(w, proto.OpQueueUnbind, reqID, classifyBindingError(err), err.Error())
	}
	return proto.WriteResponse(w, proto.OpQueueUnbind, reqID, proto.StatusOK, proto.QueueUnbindResponse{}.Encode())
}

// handleQueueBindings routes OpQueueBindings (v12).
func (s *Server) handleQueueBindings(reqID uint32, _ []byte, w io.Writer) error {
	if s.bindings == nil {
		return proto.WriteErrorResponse(w, proto.OpQueueBindings, reqID, proto.StatusInvalidRequest,
			"queue bindings not configured on this broker")
	}
	infos := s.bindings.Bindings()
	resp := proto.QueueBindingsResponse{Bindings: make([]proto.BindingInfo, 0, len(infos))}
	for _, bi := range infos {
		kind := proto.BindingKindDirect
		if bi.Kind == binding.Topic {
			kind = proto.BindingKindTopic
		}
		resp.Bindings = append(resp.Bindings, proto.BindingInfo{
			Queue:   bi.Queue,
			Pattern: bi.Pattern,
			Kind:    kind,
		})
	}
	return proto.WriteResponse(w, proto.OpQueueBindings, reqID, proto.StatusOK, resp.Encode())
}
