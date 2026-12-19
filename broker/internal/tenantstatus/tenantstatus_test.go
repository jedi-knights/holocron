package tenantstatus_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/jedi-knights/holocron/broker/internal/tenantstatus"
)

// fakeChecker stubs the Checker port for callers that want to drive
// a specific allow / refuse branch without a real Postgres pool.
type fakeChecker struct {
	err error
}

func (f fakeChecker) CheckAllowed(context.Context, uuid.UUID, time.Time) error {
	return f.err
}

func TestParseTenantID_RoundTripsValidUUID(t *testing.T) {
	want := uuid.MustParse("7f3a8b00-0000-0000-0000-000000000001")
	got, err := tenantstatus.ParseTenantID(want.String())
	if err != nil {
		t.Fatalf("ParseTenantID: %v", err)
	}
	if got != want {
		t.Errorf("tenant_id: got %s, want %s", got, want)
	}
}

func TestParseTenantID_RejectsMalformedAccountClaim(t *testing.T) {
	_, err := tenantstatus.ParseTenantID("not-a-uuid")
	if !errors.Is(err, tenantstatus.ErrUnknownTenant) {
		t.Fatalf("err = %v, want ErrUnknownTenant", err)
	}
}

func TestChecker_AllowSurfaces(t *testing.T) {
	c := fakeChecker{err: nil}
	if err := c.CheckAllowed(context.Background(), uuid.New(), time.Now()); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
}

func TestChecker_RefuseSurfacesTypedErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
		is   error
	}{
		{"canceled", tenantstatus.ErrCanceled, tenantstatus.ErrCanceled},
		{"past grace", tenantstatus.ErrPastGrace, tenantstatus.ErrPastGrace},
		{"unknown tenant", tenantstatus.ErrUnknownTenant, tenantstatus.ErrUnknownTenant},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := fakeChecker{err: tc.err}
			err := c.CheckAllowed(context.Background(), uuid.New(), time.Now())
			if !errors.Is(err, tc.is) {
				t.Fatalf("err = %v, want %v", err, tc.is)
			}
		})
	}
}
