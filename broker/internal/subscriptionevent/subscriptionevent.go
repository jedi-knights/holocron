// Package subscriptionevent implements the broker's receiving side
// of the ADR-0033 subscription-lifecycle fan-out (ADR-0006 §6).
// When login-ui's Stripe webhook listener sees invoice.* or
// customer.subscription.* events, it dispatches one call per
// affected backend to POST /internal/subscription_event. This
// package is holocron's handler.
//
// The forwarded shape is deliberately pre-processed by login-ui:
// the payload carries subscription_status ("active" / "past_due" /
// "unpaid" / "canceled") rather than a verbatim Stripe payload.
// Holocron branches on that plus the event_type and updates
// broker_tenants.{grace_until, canceled_at}. The wire path's
// connection-authz (currently in-memory quota map; future PR
// cutover to broker_tenants) reads those columns to enforce the
// 72h grace + 402 posture called out in ADR-0006 §6.
//
// Idempotency is at the SQL level, matching cutline's shape
// (cutline/internal/billing/subscriptionevent): MarkActive clears
// columns (safe to replay); StartGracePeriod is WHERE grace_until
// IS NULL (preserves earlier deadline); Cancel is unconditional.
package subscriptionevent

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jedi-knights/go-logging/pkg/logging"
)

// Event types forwarded from login-ui. Mirror cutline's constants
// (ADR-0005 §3) so operators tracking the two sides see one
// vocabulary.
const (
	EventInvoicePaid          = "invoice.paid"
	EventInvoicePaymentFailed = "invoice.payment_failed"
	EventSubscriptionUpdated  = "customer.subscription.updated"
	EventSubscriptionDeleted  = "customer.subscription.deleted"
)

// Subscription status strings Stripe emits. Mirror cutline's set.
const (
	StatusActive   = "active"
	StatusPastDue  = "past_due"
	StatusUnpaid   = "unpaid"
	StatusCanceled = "canceled"
)

// defaultGracePeriod is the 72h window ADR-0006 §6 pins at parity
// with cutline's Slice 5 default. Keeps the two backends on one
// customer-visible grace clock during a partial payment outage.
const defaultGracePeriod = 72 * time.Hour

// ErrTenantNotFound surfaces when the tenant has no broker_tenants
// row. Operators see 404 on login-ui's fan-out — a lifecycle event
// for a tenant the broker never provisioned is almost always a
// cross-wire bug worth loud failure.
var ErrTenantNotFound = errors.New("subscriptionevent: no broker tenant for tenant_id")

// TenantLifecycleUpdater is the port backing the three lifecycle
// writes. Mirrors cutline's shape so the two implementations stay
// side-by-side in operator logs.
type TenantLifecycleUpdater interface {
	// MarkActive clears BOTH grace_until and canceled_at on the
	// tenant's row — called on invoice.paid or customer.subscription.updated
	// with status=active. ErrTenantNotFound on a row miss.
	MarkActive(ctx context.Context, tenantID uuid.UUID) error

	// StartGracePeriod sets grace_until = graceUntil IF the
	// current value IS NULL. Preserves an earlier failure's
	// deadline so repeated payment_failed events do not keep
	// pushing the clock forward.
	StartGracePeriod(ctx context.Context, tenantID uuid.UUID, graceUntil time.Time) error

	// Cancel sets canceled_at UNCONDITIONALLY. Terminal;
	// subscription.deleted wins over any running grace clock.
	Cancel(ctx context.Context, tenantID uuid.UUID, canceledAt time.Time) error
}

// Handler is the business logic for POST /internal/subscription_event.
// HTTP wiring lives in http.go.
type Handler struct {
	updater     TenantLifecycleUpdater
	logger      logging.Logger
	now         func() time.Time
	gracePeriod time.Duration
}

// Config carries Handler dependencies.
type Config struct {
	Updater     TenantLifecycleUpdater
	Logger      logging.Logger
	Now         func() time.Time
	GracePeriod time.Duration
}

// New returns a Handler or an error on any missing required dep.
func New(cfg Config) (*Handler, error) {
	if cfg.Updater == nil {
		return nil, errors.New("subscriptionevent: Updater is required")
	}
	if cfg.Logger == nil {
		return nil, errors.New("subscriptionevent: Logger is required")
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	grace := cfg.GracePeriod
	if grace <= 0 {
		grace = defaultGracePeriod
	}
	return &Handler{
		updater:     cfg.Updater,
		logger:      cfg.Logger,
		now:         now,
		gracePeriod: grace,
	}, nil
}

// Event is the handler's domain input. HTTP shape translation lives
// in http.go so an alternate caller (operator CLI replaying a lost
// event) can reuse Handler.Process.
type Event struct {
	TenantID             uuid.UUID
	BundleID             string
	StripeEventID        string
	StripeEventType      string
	StripeSubscriptionID string
	StripeInvoiceID      string
	SubscriptionStatus   string
}

// Process applies the lifecycle change implied by event. Decision
// table matches cutline's subscriptionevent (ADR-0005 §3) so the
// two backends branch on identical rules:
//
//	invoice.paid                                       → MarkActive
//	customer.subscription.updated + active             → MarkActive
//	invoice.payment_failed                             → StartGracePeriod
//	customer.subscription.updated + past_due|unpaid    → StartGracePeriod
//	customer.subscription.updated + canceled           → Cancel
//	customer.subscription.deleted                      → Cancel
//
// Unknown combinations are accepted with a log entry — Stripe's
// schema evolves and refusing unknown-but-harmless shapes would
// make the whole fan-out fail unnecessarily.
func (h *Handler) Process(ctx context.Context, event Event) error {
	action, ok := resolveAction(event.StripeEventType, event.SubscriptionStatus)
	if !ok {
		h.logger.InfoContext(ctx, "subscriptionevent: no-op for event",
			"event_id", event.StripeEventID,
			"event_type", event.StripeEventType,
			"status", event.SubscriptionStatus,
			"tenant_id", event.TenantID.String())
		return nil
	}
	return h.dispatch(ctx, event, action)
}

// action is the resolved lifecycle operation. Resolving before I/O
// keeps Process branch-light.
type action int

const (
	actionNone action = iota
	actionMarkActive
	actionStartGrace
	actionCancel
)

// resolveAction encodes the decision table from Process's docstring.
func resolveAction(eventType, status string) (action, bool) {
	if eventType == EventSubscriptionDeleted {
		return actionCancel, true
	}
	if eventType == EventInvoicePaid {
		return actionMarkActive, true
	}
	if eventType == EventInvoicePaymentFailed {
		return actionStartGrace, true
	}
	if eventType == EventSubscriptionUpdated {
		switch status {
		case StatusActive:
			return actionMarkActive, true
		case StatusPastDue, StatusUnpaid:
			return actionStartGrace, true
		case StatusCanceled:
			return actionCancel, true
		}
	}
	return actionNone, false
}

// dispatch applies the resolved action. Split so Process + dispatch
// each stay under the gocyclo cap.
func (h *Handler) dispatch(ctx context.Context, event Event, a action) error {
	now := h.now().UTC()
	switch a {
	case actionMarkActive:
		if err := h.updater.MarkActive(ctx, event.TenantID); err != nil {
			return fmt.Errorf("mark active: %w", err)
		}
		h.logger.InfoContext(ctx, "subscriptionevent: marked active",
			"event_id", event.StripeEventID,
			"tenant_id", event.TenantID.String())
	case actionStartGrace:
		graceUntil := now.Add(h.gracePeriod)
		if err := h.updater.StartGracePeriod(ctx, event.TenantID, graceUntil); err != nil {
			return fmt.Errorf("start grace period: %w", err)
		}
		h.logger.WarnContext(ctx, "subscriptionevent: grace period started",
			"event_id", event.StripeEventID,
			"tenant_id", event.TenantID.String(),
			"grace_until", graceUntil.Format(time.RFC3339))
	case actionCancel:
		if err := h.updater.Cancel(ctx, event.TenantID, now); err != nil {
			return fmt.Errorf("cancel: %w", err)
		}
		h.logger.WarnContext(ctx, "subscriptionevent: canceled",
			"event_id", event.StripeEventID,
			"tenant_id", event.TenantID.String(),
			"canceled_at", now.Format(time.RFC3339))
	}
	return nil
}
