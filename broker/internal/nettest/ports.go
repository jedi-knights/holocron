// Package nettest allocates TCP ports for tests that must know an
// address before the code under test binds it.
//
// Most tests do not need this: pass "127.0.0.1:0" and read the chosen
// address back from the listener. Use this package only when the
// address has to be decided in advance — a Raft cluster must be told
// every peer's address before any node starts, so no node can have
// bound yet when the addresses are picked.
package nettest

import (
	"errors"
	"net"
	"syscall"
	"testing"
)

// FreePorts returns n localhost addresses with OS-chosen ports,
// guaranteed distinct from one another.
//
// Every probe listener is held open until the whole batch has been
// chosen, then all are closed. Probing one port at a time — open, read
// the address, close, repeat — lets the OS hand back the port it just
// reclaimed, so two peers of the same cluster can be told to bind the
// same address, and one of them fails on a cluster the test built
// itself.
//
// The remaining window, between the close here and the caller's bind,
// cannot be closed from inside the process: the OS offers no way to
// reserve a port without holding it. Package test binaries run
// concurrently under `go test ./...`, so a neighbouring package can
// still claim one. Callers must therefore treat "address already in
// use" as retryable — see WithFreshPorts.
func FreePorts(t *testing.T, n int) []string {
	t.Helper()
	if n <= 0 {
		t.Fatalf("nettest: FreePorts needs a positive count, got %d", n)
	}
	lns := make([]net.Listener, 0, n)
	defer func() {
		for _, ln := range lns {
			_ = ln.Close()
		}
	}()
	addrs := make([]string, n)
	for i := range n {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("nettest: probe %d of %d: %v", i+1, n, err)
		}
		lns = append(lns, ln)
		addrs[i] = ln.Addr().String()
	}
	return addrs
}

// IsAddrInUse reports whether err is a bind failure for an address
// another socket already holds — the one failure mode a fresh batch of
// ports can resolve. Anything else is a real error and must not be
// retried.
func IsAddrInUse(err error) bool {
	return err != nil && errors.Is(err, syscall.EADDRINUSE)
}

// WithFreshPorts calls build with n pre-allocated addresses, retrying
// with a new batch for as long as build reports "address already in
// use".
//
// build must leave nothing running when it returns an error, because
// it may be called again. Any other error, and exhausting the
// attempts, fails the test.
func WithFreshPorts(t *testing.T, n int, build func(addrs []string) error) {
	t.Helper()
	// Each attempt re-probes, so a loser only re-races on the handful
	// of ports it actually needs. Five is well past the point where a
	// repeated collision means something other than bad luck.
	const attempts = 5
	var err error
	for range attempts {
		if err = build(FreePorts(t, n)); err == nil {
			return
		}
		if !IsAddrInUse(err) {
			t.Fatalf("nettest: %v", err)
		}
	}
	t.Fatalf("nettest: %d attempts all lost the port race, last: %v", attempts, err)
}
