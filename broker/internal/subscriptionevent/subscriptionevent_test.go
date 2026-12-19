package subscriptionevent_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jedi-knights/go-logging/pkg/logging"

	"github.com/jedi-knights/holocron/broker/internal/subscriptionevent"
)

type fakeUpdater struct {
	active     int
	grace      int
	cancel     int
	lastTenant uuid.UUID
	lastGrace  time.Time
	lastCancel time.Time
	err        error
}

func (f *fakeUpdater) MarkActive(_ context.Context, tenantID uuid.UUID) error {
	f.active++
	f.lastTenant = tenantID
	return f.err
}

func (f *fakeUpdater) StartGracePeriod(_ context.Context, tenantID uuid.UUID, graceUntil time.Time) error {
	f.grace++
	f.lastTenant = tenantID
	f.lastGrace = graceUntil
	return f.err
}

func (f *fakeUpdater) Cancel(_ context.Context, tenantID uuid.UUID, canceledAt time.Time) error {
	f.cancel++
	f.lastTenant = tenantID
	f.lastCancel = canceledAt
	return f.err
}

func testLogger() logging.Logger {
	return logging.New(logging.Config{Output: io.Discard})
}

var frozen = time.Unix(1_700_000_000, 0).UTC()

func newHandler(t *testing.T, upd *fakeUpdater) *subscriptionevent.Handler {
	t.Helper()
	h, err := subscriptionevent.New(subscriptionevent.Config{
		Updater: upd,
		Logger:  testLogger(),
		Now:     func() time.Time { return frozen },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return h
}

func baseEvent() subscriptionevent.Event {
	return subscriptionevent.Event{
		TenantID:             uuid.MustParse("00000000-0000-0000-0000-000000000001"),
		BundleID:             "holocron-broker-pro",
		StripeEventID:        "evt_1",
		StripeEventType:      subscriptionevent.EventSubscriptionUpdated,
		StripeSubscriptionID: "sub_1",
		SubscriptionStatus:   subscriptionevent.StatusActive,
	}
}

func TestProcess_InvoicePaidMarksActive(t *testing.T) {
	upd := &fakeUpdater{}
	h := newHandler(t, upd)
	ev := baseEvent()
	ev.StripeEventType = subscriptionevent.EventInvoicePaid
	ev.SubscriptionStatus = ""

	if err := h.Process(context.Background(), ev); err != nil {
		t.Fatalf("Process: %v", err)
	}
	if upd.active != 1 {
		t.Errorf("MarkActive calls = %d, want 1", upd.active)
	}
}

func TestProcess_PaymentFailedStartsGrace(t *testing.T) {
	upd := &fakeUpdater{}
	h := newHandler(t, upd)
	ev := baseEvent()
	ev.StripeEventType = subscriptionevent.EventInvoicePaymentFailed

	if err := h.Process(context.Background(), ev); err != nil {
		t.Fatalf("Process: %v", err)
	}
	if upd.grace != 1 {
		t.Errorf("StartGracePeriod calls = %d, want 1", upd.grace)
	}
	wantGrace := frozen.Add(72 * time.Hour)
	if !upd.lastGrace.Equal(wantGrace) {
		t.Errorf("graceUntil = %v, want %v", upd.lastGrace, wantGrace)
	}
}

func TestProcess_SubscriptionDeletedCancels(t *testing.T) {
	upd := &fakeUpdater{}
	h := newHandler(t, upd)
	ev := baseEvent()
	ev.StripeEventType = subscriptionevent.EventSubscriptionDeleted

	if err := h.Process(context.Background(), ev); err != nil {
		t.Fatalf("Process: %v", err)
	}
	if upd.cancel != 1 {
		t.Errorf("Cancel calls = %d, want 1", upd.cancel)
	}
	if !upd.lastCancel.Equal(frozen) {
		t.Errorf("canceledAt = %v, want %v", upd.lastCancel, frozen)
	}
}

func TestProcess_SubscriptionUpdatedByStatus(t *testing.T) {
	cases := []struct {
		name        string
		status      string
		wantActiveN int
		wantGraceN  int
		wantCancelN int
	}{
		{"active", subscriptionevent.StatusActive, 1, 0, 0},
		{"past_due", subscriptionevent.StatusPastDue, 0, 1, 0},
		{"unpaid", subscriptionevent.StatusUnpaid, 0, 1, 0},
		{"canceled", subscriptionevent.StatusCanceled, 0, 0, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			upd := &fakeUpdater{}
			h := newHandler(t, upd)
			ev := baseEvent()
			ev.StripeEventType = subscriptionevent.EventSubscriptionUpdated
			ev.SubscriptionStatus = tc.status
			if err := h.Process(context.Background(), ev); err != nil {
				t.Fatalf("Process: %v", err)
			}
			if upd.active != tc.wantActiveN {
				t.Errorf("MarkActive = %d, want %d", upd.active, tc.wantActiveN)
			}
			if upd.grace != tc.wantGraceN {
				t.Errorf("StartGracePeriod = %d, want %d", upd.grace, tc.wantGraceN)
			}
			if upd.cancel != tc.wantCancelN {
				t.Errorf("Cancel = %d, want %d", upd.cancel, tc.wantCancelN)
			}
		})
	}
}

func TestProcess_UnknownComboIsNoOp(t *testing.T) {
	upd := &fakeUpdater{}
	h := newHandler(t, upd)
	ev := baseEvent()
	ev.StripeEventType = "customer.subscription.trial_will_end"

	if err := h.Process(context.Background(), ev); err != nil {
		t.Fatalf("Process: %v", err)
	}
	if upd.active+upd.grace+upd.cancel != 0 {
		t.Errorf("unexpected updater calls: active=%d grace=%d cancel=%d", upd.active, upd.grace, upd.cancel)
	}
}

func TestProcess_TenantNotFoundSurfaces(t *testing.T) {
	upd := &fakeUpdater{err: subscriptionevent.ErrTenantNotFound}
	h := newHandler(t, upd)
	ev := baseEvent()
	ev.StripeEventType = subscriptionevent.EventSubscriptionDeleted

	err := h.Process(context.Background(), ev)
	if !errors.Is(err, subscriptionevent.ErrTenantNotFound) {
		t.Fatalf("err = %v, want ErrTenantNotFound", err)
	}
}

func TestNew_RejectsMissingDeps(t *testing.T) {
	cases := []struct {
		name string
		cfg  subscriptionevent.Config
	}{
		{"nil Updater", subscriptionevent.Config{Logger: testLogger()}},
		{"nil Logger", subscriptionevent.Config{Updater: &fakeUpdater{}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := subscriptionevent.New(tc.cfg); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}
