package queue

import (
	"errors"
	"time"

	"github.com/jedi-knights/holocron/proto"
)

// DeliveryID is the broker-assigned identifier for one in-flight delivery
// attempt. Monotonic within a manager instance; not globally unique
// across restarts in the in-memory implementation (slice 4 adds the
// durable mapping).
type DeliveryID uint64

// Delivery represents one message in flight to a consumer. The Manager
// hands a Delivery to Consume; the consumer either Acks (which removes
// the message from the queue) or Nacks (which makes it available for
// redelivery).
type Delivery struct {
	// ID is the broker-assigned delivery identifier used by Ack and
	// Nack to refer to this delivery attempt. Distinct from any
	// message-body identifier a caller may have attached.
	ID DeliveryID

	// Queue is the name of the queue this delivery came from.
	Queue string

	// Consumer is the consumer identifier the broker recorded on the
	// Consume call that produced this delivery. Used downstream for
	// observability and (in later slices) to scope redelivery.
	Consumer string

	// Record is the message body as it entered the queue via Publish.
	// Ownership flows to the caller; the Manager does not retain a
	// reference after Consume returns.
	Record proto.Record

	// DeliveryCount is the number of times this message has been
	// handed to a consumer. First delivery = 1. Slice 2 increments
	// on redelivery after visibility timeout; slice 1 always returns 1.
	DeliveryCount int32

	// MessageGroup is the message group this delivery belongs to,
	// or "" for an ungrouped record. While it is non-empty and this
	// delivery is in flight, the broker withholds the rest of the
	// group from every consumer, so handling it in order is safe.
	MessageGroup string

	// DeadlineAt is the instant after which the delivery becomes
	// available for redelivery to another consumer (or the same
	// consumer, after Sweep). Zero value means the queue has no
	// visibility timeout configured — the delivery stays in flight
	// until an explicit Ack or Nack. Set by Consume as
	// `now + queue.visibilityTimeout` when the queue was created with
	// WithVisibilityTimeout.
	DeadlineAt time.Time
}

// Sentinel errors a caller can test against via errors.Is.
var (
	// ErrQueueExists is returned by CreateQueue when a queue with the
	// supplied name is already registered.
	ErrQueueExists = errors.New("queue: queue already exists")

	// ErrQueueNotFound is returned by any queue-scoped operation
	// (Publish, Consume, Ack, Nack) when the named queue does not
	// exist.
	ErrQueueNotFound = errors.New("queue: queue not found")

	// ErrDeliveryNotFound is returned by Ack and Nack when the
	// supplied DeliveryID is not in flight. Covers both "never
	// existed" and "already acked/nacked."
	ErrDeliveryNotFound = errors.New("queue: delivery not found")

	// ErrInvalidQueueName is returned by CreateQueue when the name is
	// empty or starts with a reserved prefix (see ADR-0006).
	ErrInvalidQueueName = errors.New("queue: invalid queue name")

	// ErrDeadLetterQueueNotFound is returned by CreateQueue when the
	// caller requests a dead-letter queue (via WithDeadLetterQueue)
	// whose target name is not already registered. Dead-letter
	// routing requires the DLQ exist before the source queue is
	// created so misrouted messages do not fall into a hole.
	ErrDeadLetterQueueNotFound = errors.New("queue: dead-letter queue not found")

	// ErrInvalidMaxDeliveryCount is returned by CreateQueue when
	// WithMaxDeliveryCount is supplied a non-positive value. The
	// option is meaningless at <= 0 — a zero bound means "deliver
	// zero times," which no caller intends.
	ErrInvalidMaxDeliveryCount = errors.New("queue: max delivery count must be positive")

	// ErrInvalidDelay is returned by Publish when WithDelay is
	// supplied a negative duration or one exceeding MaxDelay. A
	// negative delay is rejected rather than clamped to zero so a
	// unit-conversion bug at the call site surfaces instead of
	// silently publishing the record for immediate delivery.
	ErrInvalidDelay = errors.New("queue: delay must be between zero and MaxDelay")

	// ErrNameConflict is returned by CreateQueue when the supplied
	// name is already taken by another model kind (log topic,
	// pub/sub subject). Enforces the one-namespace-per-account rule
	// from ADR-0004. Only fires when the Manager was constructed
	// with WithNameExistsChecker; otherwise cross-model collisions
	// are not detected at this layer.
	ErrNameConflict = errors.New("queue: name already in use by another model kind")
)
