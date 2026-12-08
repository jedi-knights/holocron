package server

import (
	"bufio"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/broker"
	"github.com/jedi-knights/holocron/broker/internal/storage"
	"github.com/jedi-knights/holocron/broker/internal/topic"
	"github.com/jedi-knights/holocron/proto"
)

// The connection registry is what finally makes producers observable:
// before it, the server kept conns as a bare set, the Principal lived
// only as a stack local in serveConn, and no per-connection counters
// existed, so nothing could attribute a produce to an identity.
//
// These tests drive a real listener over the real wire protocol, which
// is the connection's actual contract. They assert on what an operator
// would see via ClientSnapshot, not on how the registry stores it.

// newRegistryServer starts a server with one topic ready for produces.
func newRegistryServer(t *testing.T) (*Server, string) {
	t.Helper()

	reg := topic.NewRegistry()
	b := broker.New(storage.NewMemoryStore(), reg)
	if err := b.CreateTopic(topic.Spec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	s := New(b)
	addr, err := s.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, addr.String()
}

// dialHandshake opens a connection and completes the handshake with the
// supplied clientID, returning the conn and a reader positioned after
// the handshake response.
func dialHandshake(t *testing.T, addr, clientID string) (net.Conn, *bufio.Reader) {
	t.Helper()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	hs := proto.HandshakeRequest{Version: proto.WireVersion, ClientID: clientID}
	if err := proto.WriteFrame(conn, proto.OpHandshake, 0, hs.Encode()); err != nil {
		t.Fatalf("handshake write: %v", err)
	}
	r := bufio.NewReader(conn)
	if _, _, _, err := proto.ReadFrame(r); err != nil {
		t.Fatalf("handshake read: %v", err)
	}
	return conn, r
}

// roundTrip sends one request and reads its response, so the caller
// knows the server has finished counting it.
func roundTrip(t *testing.T, conn net.Conn, r *bufio.Reader, op proto.OpCode, body []byte) {
	t.Helper()

	if err := proto.WriteFrame(conn, op, 1, body); err != nil {
		t.Fatalf("write op 0x%02x: %v", byte(op), err)
	}
	if _, _, _, err := proto.ReadFrame(r); err != nil {
		t.Fatalf("read op 0x%02x: %v", byte(op), err)
	}
}

func TestClientSnapshot_EmptyWithNoConnections(t *testing.T) {
	// Arrange
	s, _ := newRegistryServer(t)

	// Act
	got := s.ClientSnapshot()

	// Assert
	if len(got) != 0 {
		t.Errorf("ClientSnapshot on an idle server: got %d entries, want 0", len(got))
	}
}

func TestClientSnapshot_ReportsHandshakeMetadata(t *testing.T) {
	// Arrange
	s, addr := newRegistryServer(t)
	before := time.Now()

	// Act
	_, _ = dialHandshake(t, addr, "orders-ingest-7")

	// Assert
	got := waitForClients(t, s, 1)
	c := got[0]
	if c.ClientID != "orders-ingest-7" {
		t.Errorf("ClientID: got %q, want %q", c.ClientID, "orders-ingest-7")
	}
	if c.ConnID == 0 {
		t.Error("ConnID: got 0, want a nonzero allocated id")
	}
	if c.RemoteAddr == "" {
		t.Error("RemoteAddr: empty, want the client's address")
	}
	if c.ConnectedAt.Before(before) {
		t.Errorf("ConnectedAt %v predates the dial at %v", c.ConnectedAt, before)
	}
}

func TestClientSnapshot_OmitsClientIDWhenNotSupplied(t *testing.T) {
	// Arrange: an SDK that predates the field sends no clientID. The
	// connection must still be listed — just unlabeled.
	s, addr := newRegistryServer(t)

	// Act
	_, _ = dialHandshake(t, addr, "")

	// Assert
	got := waitForClients(t, s, 1)
	if got[0].ClientID != "" {
		t.Errorf("ClientID: got %q, want empty", got[0].ClientID)
	}
	if got[0].ConnID == 0 {
		t.Error("an unlabeled connection must still be registered")
	}
}

func TestClientSnapshot_DerivesRoleFromOpCounters(t *testing.T) {
	// A Holocron connection has no intrinsic role — role is inferred
	// from which opcodes it has actually sent. This is the property the
	// "Producers" view in the dashboard rests on, so pin all four
	// states.
	tests := []struct {
		name     string
		send     func(t *testing.T, conn net.Conn, r *bufio.Reader)
		wantRole string
	}{
		{
			name:     "handshake only is idle",
			send:     func(*testing.T, net.Conn, *bufio.Reader) {},
			wantRole: "idle",
		},
		{
			name: "produce only is producer",
			send: func(t *testing.T, conn net.Conn, r *bufio.Reader) {
				roundTrip(t, conn, r, proto.OpProduce, proto.ProduceRequest{
					Topic: "events", Partition: 0,
					Record: proto.Record{Value: []byte("v")},
				}.Encode())
			},
			wantRole: "producer",
		},
		{
			name: "fetch only is consumer",
			send: func(t *testing.T, conn net.Conn, r *bufio.Reader) {
				roundTrip(t, conn, r, proto.OpFetch, proto.FetchRequest{
					Topic: "events", Partition: 0, FromOffset: 0, MaxRecords: 1,
				}.Encode())
			},
			wantRole: "consumer",
		},
		{
			name: "both is mixed",
			send: func(t *testing.T, conn net.Conn, r *bufio.Reader) {
				roundTrip(t, conn, r, proto.OpProduce, proto.ProduceRequest{
					Topic: "events", Partition: 0,
					Record: proto.Record{Value: []byte("v")},
				}.Encode())
				roundTrip(t, conn, r, proto.OpFetch, proto.FetchRequest{
					Topic: "events", Partition: 0, FromOffset: 0, MaxRecords: 1,
				}.Encode())
			},
			wantRole: "mixed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Arrange
			s, addr := newRegistryServer(t)
			conn, r := dialHandshake(t, addr, "probe")

			// Act
			tt.send(t, conn, r)

			// Assert
			got := waitForClients(t, s, 1)
			if got[0].Role != tt.wantRole {
				t.Errorf("Role: got %q, want %q (produce=%d fetch=%d)",
					got[0].Role, tt.wantRole, got[0].ProduceRequests, got[0].FetchRequests)
			}
		})
	}
}

func TestClientSnapshot_CountsEachRequest(t *testing.T) {
	// Arrange
	s, addr := newRegistryServer(t)
	conn, r := dialHandshake(t, addr, "counter")

	// Act: three produces on one connection.
	for i := 0; i < 3; i++ {
		roundTrip(t, conn, r, proto.OpProduce, proto.ProduceRequest{
			Topic: "events", Partition: 0,
			Record: proto.Record{Value: []byte("v")},
		}.Encode())
	}

	// Assert
	got := waitForClients(t, s, 1)
	if got[0].ProduceRequests != 3 {
		t.Errorf("ProduceRequests: got %d, want 3", got[0].ProduceRequests)
	}
	if got[0].LastActivityAt.Before(got[0].ConnectedAt) {
		t.Errorf("LastActivityAt %v predates ConnectedAt %v", got[0].LastActivityAt, got[0].ConnectedAt)
	}
}

func TestClientSnapshot_DropsClosedConnections(t *testing.T) {
	// Arrange
	s, addr := newRegistryServer(t)
	conn, _ := dialHandshake(t, addr, "transient")
	waitForClients(t, s, 1)

	// Act
	_ = conn.Close()

	// Assert
	waitForClients(t, s, 0)
}

func TestClientSnapshot_UnderChurn(t *testing.T) {
	// This is the test that earns the "no broker-wide lock" claim:
	// dialers and snapshotters hammer the registry concurrently, so
	// -race will surface any unsynchronized read of the identity
	// fields written once after handshake.
	s, addr := newRegistryServer(t)

	const (
		dialers     = 8
		perDialer   = 10
		snapshotter = 4
	)

	stop := make(chan struct{})
	// Two groups, deliberately: the snapshotters only exit once stop is
	// closed, and stop is closed only once the dialers are done. One
	// shared group would wait on goroutines that are waiting on the
	// wait itself.
	var dialWG, snapWG sync.WaitGroup

	snapWG.Add(snapshotter)
	for i := 0; i < snapshotter; i++ {
		go func() {
			defer snapWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				for _, c := range s.ClientSnapshot() {
					// Touch every field a reader would render.
					_ = c.ClientID + c.RemoteAddr + c.Subject + c.Account + c.Role
					_ = c.ProduceRequests + c.FetchRequests
				}
			}
		}()
	}

	dialWG.Add(dialers)
	for i := 0; i < dialers; i++ {
		go func() {
			defer dialWG.Done()
			for j := 0; j < perDialer; j++ {
				conn, err := net.Dial("tcp", addr)
				if err != nil {
					return
				}
				hs := proto.HandshakeRequest{Version: proto.WireVersion, ClientID: "churn"}
				if err := proto.WriteFrame(conn, proto.OpHandshake, 0, hs.Encode()); err == nil {
					_, _, _, _ = proto.ReadFrame(bufio.NewReader(conn))
				}
				_ = conn.Close()
			}
		}()
	}

	dialWG.Wait()
	close(stop)
	snapWG.Wait()
}

// waitForClients polls until the registry reports want entries, so the
// tests do not race serveConn's registration or cleanup.
func waitForClients(t *testing.T, s *Server, want int) []ClientInfo {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)
	var got []ClientInfo
	for time.Now().Before(deadline) {
		got = s.ClientSnapshot()
		if len(got) == want {
			return got
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("ClientSnapshot settled at %d entries, want %d", len(got), want)
	return nil
}
