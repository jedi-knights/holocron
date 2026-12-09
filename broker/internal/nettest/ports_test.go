package nettest_test

import (
	"errors"
	"net"
	"syscall"
	"testing"

	"github.com/jedi-knights/holocron/broker/internal/nettest"
)

// TestFreePorts_ReturnsDistinctAddresses pins the property a
// one-at-a-time helper cannot guarantee: a batch of pre-allocated
// addresses must not contain the same port twice.
//
// Probing with "open, read addr, close" and then probing again lets
// the OS hand back the port it just reclaimed, so two peers in the
// same cluster could be told to bind the same address — one of them
// then fails on a cluster the test itself built. Holding every probe
// listener open until the whole batch is chosen rules that out by
// construction.
func TestFreePorts_ReturnsDistinctAddresses(t *testing.T) {
	// Arrange / Act
	const n = 24
	addrs := nettest.FreePorts(t, n)

	// Assert
	if len(addrs) != n {
		t.Fatalf("got %d addresses, want %d", len(addrs), n)
	}
	seen := make(map[string]int, n)
	for i, a := range addrs {
		if _, _, err := net.SplitHostPort(a); err != nil {
			t.Errorf("addrs[%d] = %q: not host:port: %v", i, a, err)
		}
		if prev, dup := seen[a]; dup {
			t.Errorf("addrs[%d] duplicates addrs[%d]: both %s", i, prev, a)
		}
		seen[a] = i
	}
}

// TestFreePorts_AddressesAreBindable verifies the probe listeners are
// released by the time the batch is returned — otherwise every caller
// would fail to bind the address it was just handed.
func TestFreePorts_AddressesAreBindable(t *testing.T) {
	// Arrange / Act
	addrs := nettest.FreePorts(t, 8)

	// Assert
	for _, a := range addrs {
		ln, err := net.Listen("tcp", a)
		if err != nil {
			t.Fatalf("listen %s: %v", a, err)
		}
		_ = ln.Close()
	}
}

// TestWithFreshPorts_RetriesOnAddrInUse proves a lost port race is
// retried with a different batch rather than failing the test, and
// that the retry gets addresses it can actually use.
func TestWithFreshPorts_RetriesOnAddrInUse(t *testing.T) {
	// Arrange — fail the first two attempts the way a real bind does.
	var attempts int
	var seen []string

	// Act
	nettest.WithFreshPorts(t, 2, func(addrs []string) error {
		attempts++
		seen = append(seen, addrs...)
		if attempts < 3 {
			return &net.OpError{
				Op: "listen", Net: "tcp",
				Err: syscall.EADDRINUSE,
			}
		}
		return nil
	})

	// Assert
	if attempts != 3 {
		t.Errorf("build called %d times, want 3", attempts)
	}
	for _, a := range seen {
		ln, err := net.Listen("tcp", a)
		if err != nil {
			t.Errorf("handed out unusable address %s: %v", a, err)
			continue
		}
		_ = ln.Close()
	}
}

// TestIsAddrInUse_OnlyMatchesBindCollisions guards the retry
// predicate: retrying anything else would loop over a real failure
// and report it five attempts late, or mask it entirely.
func TestIsAddrInUse_OnlyMatchesBindCollisions(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "unrelated", err: errors.New("boom"), want: false},
		{name: "connection refused", err: &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, want: false},
		{name: "bare EADDRINUSE", err: syscall.EADDRINUSE, want: true},
		{name: "wrapped in OpError", err: &net.OpError{Op: "listen", Err: syscall.EADDRINUSE}, want: true},
		{
			name: "wrapped twice",
			err:  errors.Join(errors.New("cluster: tcp transport"), &net.OpError{Op: "listen", Err: syscall.EADDRINUSE}),
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := nettest.IsAddrInUse(tt.err); got != tt.want {
				t.Errorf("IsAddrInUse(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}
