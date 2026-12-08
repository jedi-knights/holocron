package server

import (
	"bufio"
	"net"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/broker"
	"github.com/jedi-knights/holocron/broker/internal/metrics"
	"github.com/jedi-knights/holocron/broker/internal/storage"
	"github.com/jedi-knights/holocron/broker/internal/topic"
	"github.com/jedi-knights/holocron/proto"
)

// TestServeConn_UpdatesConnectionAndRequestGauges exercises the
// multiplexing-visibility surface end-to-end: a real listener, a
// real client dial, a handshake that goes through serveConn, and
// a poll that verifies OpenConnections is 1 while the conn is held
// and returns to 0 after it closes. Request-in-flight is sampled
// synchronously during handshake — at least one request must have
// transited `dispatchStarted/Finished` by the time the handshake
// response arrives.
func TestServeConn_UpdatesConnectionAndRequestGauges(t *testing.T) {
	// Arrange: a broker with a metrics registry wired.
	m := metrics.New()
	b := broker.New(
		storage.NewMemoryStore(),
		topic.NewRegistry(),
		broker.WithMetrics(m),
	)
	s := New(b)
	addr, err := s.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	conn, err := net.Dial("tcp", addr.String())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	// Act: send the handshake and read its response. Doing the
	// round-trip guarantees serveConn has advanced past the entry
	// gauge Inc.
	hs := proto.HandshakeRequest{Version: proto.WireVersion}
	if err := proto.WriteFrame(conn, proto.OpHandshake, 0, hs.Encode()); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	r := bufio.NewReader(conn)
	if _, _, _, err := proto.ReadFrame(r); err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}

	// Assert — OpenConnections reflects the held conn.
	if got := m.OpenConnections(); got != 1 {
		t.Errorf("OpenConnections during conn: got %d, want 1", got)
	}

	// Close and wait up to 1s for the server's deferred decrement
	// to run. Polling because the Dec happens on the serveConn
	// goroutine, not the client's Close.
	_ = conn.Close()
	if !waitForInt64(func() int64 { return m.OpenConnections() }, 0, time.Second) {
		t.Errorf("OpenConnections after close: got %d, want 0", m.OpenConnections())
	}

	// InFlightRequests must return to zero as well — every Inc is
	// paired with a Dec on the dispatch path.
	if got := m.InFlightRequests(); got != 0 {
		t.Errorf("InFlightRequests after close: got %d, want 0", got)
	}
}

// waitForInt64 polls fn until it equals want, up to timeout. Returns
// true if the value was observed in time.
func waitForInt64(fn func() int64, want int64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() == want {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return fn() == want
}
