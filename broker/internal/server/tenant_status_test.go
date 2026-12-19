package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/broker/internal/tenantstatus"
	"github.com/jedi-knights/holocron/proto"
)

// fakeChecker is a server-internal Checker double that drives one
// branch per test. kept in this file (not the package's auth_test.go)
// so unrelated handshake tests do not pick it up by accident.
type fakeChecker struct {
	called int
	lastID uuid.UUID
	err    error
}

func (f *fakeChecker) CheckAllowed(_ context.Context, tenantID uuid.UUID, _ time.Time) error {
	f.called++
	f.lastID = tenantID
	return f.err
}

func TestServer_Handshake_TenantStatusBypassedWhenCheckerUnwired(t *testing.T) {
	// Pre-portal / operator posture — no checker, every handshake
	// admits regardless of what broker_tenants might carry.
	s := New(nil)
	in, out := newHandshakeFrame(t, proto.HandshakeRequest{Version: proto.WireVersion})

	if _, _, err := s.handshake(in, out); err != nil {
		t.Fatalf("handshake: %v", err)
	}
}

func TestServer_Handshake_TenantStatusBypassedForOperatorPrincipal(t *testing.T) {
	// Checker wired but Principal.Account is empty — the gate
	// short-circuits per ADR-0006 §1. The checker must not be called.
	checker := &fakeChecker{err: tenantstatus.ErrCanceled}
	s := New(nil)
	s.SetTenantStatusChecker(checker)
	in, out := newHandshakeFrame(t, proto.HandshakeRequest{Version: proto.WireVersion})

	if _, _, err := s.handshake(in, out); err != nil {
		t.Fatalf("handshake: %v", err)
	}
	if checker.called != 0 {
		t.Errorf("checker.called = %d, want 0 (operator bypass)", checker.called)
	}
}

func TestGateTenantStatus_RefusesCanceledTenant(t *testing.T) {
	checker := &fakeChecker{err: tenantstatus.ErrCanceled}
	s := New(nil)
	s.SetTenantStatusChecker(checker)
	tenantID := uuid.MustParse("7f3a8b00-0000-0000-0000-000000000001")

	err := s.gateTenantStatus(auth.Principal{Account: tenantID.String()})

	if !errors.Is(err, tenantstatus.ErrCanceled) {
		t.Fatalf("err = %v, want ErrCanceled", err)
	}
	if checker.lastID != tenantID {
		t.Errorf("checker.lastID = %s, want %s", checker.lastID, tenantID)
	}
}

func TestGateTenantStatus_RefusesPastGraceTenant(t *testing.T) {
	checker := &fakeChecker{err: tenantstatus.ErrPastGrace}
	s := New(nil)
	s.SetTenantStatusChecker(checker)
	tenantID := uuid.MustParse("7f3a8b00-0000-0000-0000-000000000001")

	err := s.gateTenantStatus(auth.Principal{Account: tenantID.String()})

	if !errors.Is(err, tenantstatus.ErrPastGrace) {
		t.Fatalf("err = %v, want ErrPastGrace", err)
	}
}

func TestGateTenantStatus_MalformedAccountClaimRejected(t *testing.T) {
	// Checker is wired AND the principal's account is non-empty but
	// not a UUID — the gate rejects without hitting the checker so
	// a forged claim cannot waste a Postgres round-trip.
	checker := &fakeChecker{}
	s := New(nil)
	s.SetTenantStatusChecker(checker)

	err := s.gateTenantStatus(auth.Principal{Account: "not-a-uuid"})

	if !errors.Is(err, tenantstatus.ErrUnknownTenant) {
		t.Fatalf("err = %v, want ErrUnknownTenant", err)
	}
	if checker.called != 0 {
		t.Errorf("checker.called = %d, want 0 (short-circuit on bad claim)", checker.called)
	}
}

func TestGateTenantStatus_ValidTenantAdmitted(t *testing.T) {
	checker := &fakeChecker{err: nil}
	s := New(nil)
	s.SetTenantStatusChecker(checker)
	tenantID := uuid.MustParse("7f3a8b00-0000-0000-0000-000000000001")

	if err := s.gateTenantStatus(auth.Principal{Account: tenantID.String()}); err != nil {
		t.Fatalf("expected admit, got %v", err)
	}
	if checker.called != 1 {
		t.Errorf("checker.called = %d, want 1", checker.called)
	}
}
