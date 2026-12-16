package sdk

import (
	"context"
	"errors"
	"time"

	"github.com/jedi-knights/holocron/proto"
)

// QueueDelivery is the SDK-facing shape of a single queue message
// handed to a consumer. Mirrors broker/internal/queue.Delivery with
// client-side naming: ID is a wire-stable uint64 (not the internal
// DeliveryID typedef) so it is trivially serializable in caller logs
// + transport.
type QueueDelivery struct {
	ID            uint64
	Queue         string
	Record        proto.Record
	DeliveryCount int32
	// DeadlineAt is the instant after which the delivery becomes
	// available for redelivery to another consumer. Zero value
	// means the queue has no visibility timeout configured.
	DeadlineAt time.Time
}

// QueueCreateOptions configures a new queue at CreateQueue time.
// Zero-value fields disable the corresponding policy: no visibility
// timeout, no delivery cap, no dead-letter routing.
type QueueCreateOptions struct {
	Name              string
	VisibilityTimeout time.Duration
	MaxDeliveryCount  int32
	DeadLetterQueue   string
}

// QueueTransport is the optional capability a Transport may expose
// when the broker it talks to supports the queue overlay (wire v12+).
// The SDK's QueueClient obtains one via a type assertion on Transport
// — same pattern as HighWaterTransport. Transports that do not
// implement this surface yield ErrQueueUnsupported from NewQueueClient.
type QueueTransport interface {
	// QueueCreate registers a new queue. Returns an error that
	// wraps ErrQueueExists when the name is already taken so
	// idempotent create-or-use flows can detect it.
	QueueCreate(ctx context.Context, opts QueueCreateOptions) error

	// QueuePublish appends a record to the named queue. Zero or
	// more PublishOptions configure the single publish (currently
	// just WithDelay); implementations resolve them via
	// ResolvePublishOptions.
	QueuePublish(ctx context.Context, queue string, r proto.Record, opts ...PublishOption) error

	// QueueConsume takes one pending message and hands it to the
	// consumer. Returns (nil, nil) when the queue exists but has
	// no pending messages — distinct from a transport error.
	QueueConsume(ctx context.Context, queue, consumer string) (*QueueDelivery, error)

	// QueueAck finalises a delivery. ID is the value from the
	// QueueDelivery returned by QueueConsume.
	QueueAck(ctx context.Context, deliveryID uint64) error

	// QueueNack returns a delivery for redelivery (or DLQ routing
	// if the source queue has a max-delivery-count and this
	// delivery is at the cap).
	QueueNack(ctx context.Context, deliveryID uint64) error

	// QueueFlow arms AMQP-style link credit for one (queue,
	// consumer) pair (M3 slice 4). While a credit entry exists,
	// the broker delivers at most credit messages to this consumer
	// before an Ack / Nack / visibility-timeout reclaim frees a
	// slot. Credit=0 blocks QueueConsume entirely. A (queue,
	// consumer) that never calls QueueFlow sees no cap — pre-
	// slice-4 clients keep their original unbounded behavior.
	QueueFlow(ctx context.Context, queue, consumer string, credit uint32) error
}

// ErrQueueUnsupported is returned by NewQueueClient when the supplied
// Transport does not implement QueueTransport — either because the
// broker speaks an older wire version (v11 or below) or because the
// in-process broker was not constructed with a queue manager.
var ErrQueueUnsupported = errors.New("sdk: transport does not implement QueueTransport")

// ErrQueueExists is returned by QueueTransport.QueueCreate wrapped in
// a transport error when the named queue is already registered.
// Callers testing with errors.Is can treat it as a benign idempotent
// condition.
var ErrQueueExists = errors.New("sdk: queue already exists")

// PublishOptions is the resolved form of a single queue publish's
// settings. Transports read it via ResolvePublishOptions rather than
// inspecting PublishOption values directly.
type PublishOptions struct {
	// Delay defers the record's visibility to consumers by this
	// duration — the SQS DelaySeconds primitive. The record is
	// durable the moment Publish returns; only its visibility is
	// deferred, so a broker restart inside the window still
	// delivers it on schedule. Zero means immediate delivery.
	//
	// The broker rejects negative delays and delays beyond its
	// configured maximum (24h) rather than clamping them.
	Delay time.Duration
}

// PublishOption configures one queue publish. Options are applied in
// order; later options override earlier ones.
type PublishOption func(*PublishOptions)

// WithDelay defers the published record's visibility to consumers by
// d. A delayed record does not head-of-line block records published
// after it — consumers keep receiving undeferred messages while it
// waits.
//
// Negative durations and durations above the broker's maximum are
// rejected by the broker rather than clamped, so a unit-conversion
// bug at the call site surfaces instead of publishing for immediate
// delivery.
func WithDelay(d time.Duration) PublishOption {
	return func(o *PublishOptions) { o.Delay = d }
}

// ResolvePublishOptions applies opts in order and returns the result.
// Exported for QueueTransport implementations, which need the resolved
// values to build their wire request.
func ResolvePublishOptions(opts ...PublishOption) PublishOptions {
	var o PublishOptions
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// QueueClient is a thin wrapper over QueueTransport that pins a
// specific queue + consumer identity so the common Consume/Ack/Nack
// loop does not have to repeat them on every call. Constructed via
// NewQueueClient.
type QueueClient struct {
	t        QueueTransport
	queue    string
	consumer string
}

// NewQueueClient binds t to the queue + consumer pair. Returns
// ErrQueueUnsupported if t does not implement QueueTransport. The
// client is safe for concurrent use.
func NewQueueClient(t Transport, queue, consumer string) (*QueueClient, error) {
	qt, ok := t.(QueueTransport)
	if !ok {
		return nil, ErrQueueUnsupported
	}
	return &QueueClient{t: qt, queue: queue, consumer: consumer}, nil
}

// Create forwards to the underlying transport. Separate from the
// consumer-specific Consume/Ack/Nack surface because creating a
// queue is an admin operation, not a per-consumer one.
func (c *QueueClient) Create(ctx context.Context, opts QueueCreateOptions) error {
	return c.t.QueueCreate(ctx, opts)
}

// Publish appends r to the client's bound queue. Pass WithDelay to
// defer the record's visibility to consumers.
func (c *QueueClient) Publish(ctx context.Context, r proto.Record, opts ...PublishOption) error {
	return c.t.QueuePublish(ctx, c.queue, r, opts...)
}

// Consume takes one pending message. See QueueTransport.QueueConsume
// for the empty-queue vs. error distinction.
func (c *QueueClient) Consume(ctx context.Context) (*QueueDelivery, error) {
	return c.t.QueueConsume(ctx, c.queue, c.consumer)
}

// Ack finalises a delivery.
func (c *QueueClient) Ack(ctx context.Context, deliveryID uint64) error {
	return c.t.QueueAck(ctx, deliveryID)
}

// Nack returns a delivery for redelivery.
func (c *QueueClient) Nack(ctx context.Context, deliveryID uint64) error {
	return c.t.QueueNack(ctx, deliveryID)
}

// Flow arms AMQP-style link credit for this client's (queue,
// consumer) pair. See QueueTransport.QueueFlow.
func (c *QueueClient) Flow(ctx context.Context, credit uint32) error {
	return c.t.QueueFlow(ctx, c.queue, c.consumer, credit)
}

// --- Queue bindings (ADR-0008) ---

// BindingKind selects how a queue binding's pattern is matched
// against a published topic name.
type BindingKind uint8

const (
	// BindingDirect matches the topic name exactly. The zero value,
	// so the default binding is the conservative one. A wildcard
	// metacharacter in a direct pattern is rejected by the broker
	// rather than matched literally.
	BindingDirect BindingKind = iota

	// BindingTopic matches with MQTT-style wildcards: '+' for
	// exactly one level, '#' for zero or more trailing levels.
	BindingTopic
)

// String renders the kind as the token used on the wire and in
// holocronctl output.
func (k BindingKind) String() string {
	switch k {
	case BindingDirect:
		return "direct"
	case BindingTopic:
		return "topic"
	default:
		return "unknown"
	}
}

// BindingInfo is one active queue binding.
type BindingInfo struct {
	Queue   string
	Pattern string
	Kind    BindingKind
}

// BindingTransport is the optional queue-binding surface (ADR-0008).
// A binding copies every pub/sub publish whose topic matches Pattern
// into the named durable queue, which is how one publish fans out to
// several independently-ackable consumers — each with its own
// visibility timeout, delivery count, and dead-letter queue.
//
// Obtained via a type assertion on Transport, same as QueueTransport.
// A broker running only one of the queue / pub/sub tiers does not
// implement it.
type BindingTransport interface {
	// QueueBind routes publishes matching pattern into queue. The
	// queue must already exist. Binding a pattern already bound to
	// the same queue is an error rather than a no-op, because a
	// second subscription would double-deliver.
	QueueBind(ctx context.Context, queue, pattern string, kind BindingKind) error

	// QueueUnbind detaches a (queue, pattern) binding. Unbinding
	// something that was never bound is an error so a stale
	// operator script surfaces the mismatch.
	QueueUnbind(ctx context.Context, queue, pattern string) error

	// QueueBindings returns every active binding, sorted by
	// (queue, pattern).
	QueueBindings(ctx context.Context) ([]BindingInfo, error)
}

// ErrBindingUnsupported is returned by NewBindingClient when the
// supplied Transport does not implement BindingTransport — either the
// broker predates wire v12's binding opcodes, or it runs only one of
// the two tiers bindings span.
var ErrBindingUnsupported = errors.New("sdk: transport does not implement BindingTransport")

// BindingClient is a thin wrapper over BindingTransport. Unlike
// QueueClient it pins no queue, because bindings are configured across
// queues rather than from inside one consumer's loop.
type BindingClient struct {
	t BindingTransport
}

// NewBindingClient adapts t to the binding surface. Returns
// ErrBindingUnsupported when t does not implement BindingTransport.
func NewBindingClient(t Transport) (*BindingClient, error) {
	bt, ok := t.(BindingTransport)
	if !ok {
		return nil, ErrBindingUnsupported
	}
	return &BindingClient{t: bt}, nil
}

// Bind routes publishes matching pattern into queue.
func (c *BindingClient) Bind(ctx context.Context, queue, pattern string, kind BindingKind) error {
	return c.t.QueueBind(ctx, queue, pattern, kind)
}

// Unbind detaches a (queue, pattern) binding.
func (c *BindingClient) Unbind(ctx context.Context, queue, pattern string) error {
	return c.t.QueueUnbind(ctx, queue, pattern)
}

// Bindings returns every active binding.
func (c *BindingClient) Bindings(ctx context.Context) ([]BindingInfo, error) {
	return c.t.QueueBindings(ctx)
}
