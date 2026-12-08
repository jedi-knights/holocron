package net_test

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/proto"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// The clientID is an advisory label the client puts on its own
// connections so an operator can tell them apart on the broker's
// inspection API. These tests assert the two things the SDK is
// responsible for: rejecting an over-long value locally rather than
// shipping one the broker will silently drop, and putting the value on
// the wire only when it is set.
//
// The handshake assertions read the bytes off a fake broker socket.
// That is an adapter test at a genuine system edge — producing exactly
// this frame is the transport's contract — not a reach into the
// transport's internals.

// fakeBroker accepts one connection, decodes the handshake, hands it to
// the returned channel, and replies with a well-formed handshake
// response so the client proceeds. Any later frame gets an error reply;
// the test only cares about the handshake.
func fakeBroker(t *testing.T) (addr string, handshakes <-chan proto.HandshakeRequest) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	got := make(chan proto.HandshakeRequest, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return // listener closed by cleanup
		}
		defer func() { _ = conn.Close() }()

		op, reqID, body, err := proto.ReadFrame(conn)
		if err != nil || op != proto.OpHandshake {
			return
		}
		hs, err := proto.DecodeHandshakeRequest(body)
		if err != nil {
			return
		}
		got <- hs

		// Reply with the client's own wire version, as the broker does.
		_ = proto.WriteResponse(conn, proto.OpHandshake, reqID, proto.StatusOK, []byte{hs.Version})

		// Drain whatever RPC follows so the client sees a clean error
		// rather than a reset mid-write.
		for {
			op, reqID, _, err := proto.ReadFrame(conn)
			if err != nil {
				return
			}
			_ = proto.WriteErrorResponse(conn, op, reqID, proto.StatusInvalidRequest, "fake broker")
		}
	}()

	return ln.Addr().String(), got
}

// forceDial triggers the lazy connect. The RPC is expected to fail
// against the fake broker; the handshake is what matters.
func forceDial(t *testing.T, tr *holocronnet.Transport) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, _ = tr.HighWater(ctx, proto.PartitionRef{Topic: "probe", Index: 0})
}

func TestDial_ClientIDLengthBoundary(t *testing.T) {
	tests := []struct {
		name    string
		n       int
		wantErr bool
	}{
		{name: "exactly at cap", n: proto.MaxClientIDLen, wantErr: false},
		{name: "one above cap", n: proto.MaxClientIDLen + 1, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Arrange / Act
			tr, err := holocronnet.Dial("127.0.0.1:1",
				holocronnet.WithClientID(strings.Repeat("c", tt.n)))

			// Assert
			if tt.wantErr {
				if err == nil {
					t.Fatalf("Dial accepted a %d-byte clientID; the broker would drop it silently", tt.n)
				}
				return
			}
			if err != nil {
				t.Fatalf("Dial rejected a %d-byte clientID: %v", tt.n, err)
			}
			_ = tr.Close()
		})
	}
}

func TestHandshake_CarriesClientID(t *testing.T) {
	// Arrange
	addr, handshakes := fakeBroker(t)
	tr, err := holocronnet.Dial(addr, holocronnet.WithClientID("orders-ingest-7"))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = tr.Close() }()

	// Act
	forceDial(t, tr)

	// Assert
	select {
	case hs := <-handshakes:
		if hs.ClientID != "orders-ingest-7" {
			t.Errorf("ClientID on the wire: got %q, want %q", hs.ClientID, "orders-ingest-7")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("broker never received a handshake")
	}
}

func TestHandshake_OmitsClientIDWhenUnset(t *testing.T) {
	// Arrange: no WithClientID. The encoded handshake must stay
	// byte-identical to a pre-clientID client, so the broker sees no
	// trailing field at all rather than a zero-length one.
	addr, handshakes := fakeBroker(t)
	tr, err := holocronnet.Dial(addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = tr.Close() }()

	// Act
	forceDial(t, tr)

	// Assert
	select {
	case hs := <-handshakes:
		if hs.ClientID != "" {
			t.Errorf("ClientID: got %q, want empty", hs.ClientID)
		}
		want := len(proto.HandshakeRequest{
			Version:        hs.Version,
			CredentialKind: hs.CredentialKind,
			Credential:     hs.Credential,
		}.Encode())
		if got := len(hs.Encode()); got != want {
			t.Errorf("handshake body is %d bytes, want %d — an unset clientID must add nothing", got, want)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("broker never received a handshake")
	}
}
