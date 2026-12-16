package embed_test

import (
	"context"
	"testing"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// TestQueueGroup_EndToEnd_OneInFlightPerGroup is the public-surface
// acceptance test for per-group delivery affinity: the group set via
// sdk.WithMessageGroup must traverse the SDK, the reserved
// holocron.queue.group header, and the broker's queue overlay, and
// then withhold the rest of the group while one message is in flight.
//
// Two distinct groups are published interleaved so the test also pins
// the half that makes the feature usable: ordering within a group must
// not serialize the queue as a whole.
func TestQueueGroup_EndToEnd_OneInFlightPerGroup(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	qc, err := sdk.NewQueueClient(b.Transport(), "orders", "c1")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "orders"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	other, err := sdk.NewQueueClient(b.Transport(), "orders", "c2")
	if err != nil {
		t.Fatalf("NewQueueClient(c2): %v", err)
	}
	publish := func(group, value string) {
		t.Helper()
		err := qc.Publish(ctx, proto.Record{Value: []byte(value)}, sdk.WithMessageGroup(group))
		if err != nil {
			t.Fatalf("Publish(%s/%s): %v", group, value, err)
		}
	}

	// Act
	publish("a", "a1")
	publish("b", "b1")
	publish("a", "a2")
	first, err := qc.Consume(ctx)
	if err != nil {
		t.Fatalf("Consume(c1): %v", err)
	}
	second, err := other.Consume(ctx)
	if err != nil {
		t.Fatalf("Consume(c2): %v", err)
	}

	// Assert
	if first == nil || second == nil {
		t.Fatalf("want both consumers served from distinct groups: first=%v second=%v", first, second)
	}
	if got := string(first.Record.Value); got != "a1" {
		t.Errorf("first delivery = %q, want %q", got, "a1")
	}
	if first.MessageGroup != "a" {
		t.Errorf("first.MessageGroup = %q, want %q", first.MessageGroup, "a")
	}
	// c2 must get group b's head, never a2 — group a is blocked.
	if got := string(second.Record.Value); got != "b1" {
		t.Errorf("second delivery = %q, want %q (group a must stay blocked while a1 is in flight)", got, "b1")
	}
	if second.MessageGroup != "b" {
		t.Errorf("second.MessageGroup = %q, want %q", second.MessageGroup, "b")
	}

	// Act — acking a1 releases group a's next message.
	if err := qc.Ack(ctx, first.ID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	third, err := qc.Consume(ctx)

	// Assert
	if err != nil || third == nil {
		t.Fatalf("Consume after Ack: d=%v err=%v", third, err)
	}
	if got := string(third.Record.Value); got != "a2" {
		t.Errorf("third delivery = %q, want %q (ack must release the group's next message)", got, "a2")
	}
}

// TestQueueGroup_OverTheWire proves the group survives the network
// transport in both directions: in as the reserved header on
// QueuePublishRequest, back out as the QueueConsumeResponse trailer.
// The in-process test above cannot catch a missing trailer because
// inproc reads the group straight off the broker's Delivery.
func TestQueueGroup_OverTheWire(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	_, send := dialWire(t, addr)
	status, _ := send(proto.OpQueueCreate, proto.QueueCreateRequest{Name: "orders"}.Encode())
	if status != proto.StatusOK {
		t.Fatalf("queue create: status=%v", status)
	}

	// Act — publish two records of one group, carrying the group as
	// the reserved header exactly as a non-Go SDK would.
	for _, v := range []string{"a1", "a2"} {
		status, _ = send(proto.OpQueuePublish, proto.QueuePublishRequest{
			Queue: "orders",
			Record: proto.Record{
				Value:   []byte(v),
				Headers: []proto.Header{{Key: proto.HeaderQueueGroup, Value: []byte("a")}},
			},
		}.Encode())
		if status != proto.StatusOK {
			t.Fatalf("publish %s: status=%v", v, status)
		}
	}
	status, body := send(proto.OpQueueConsume,
		proto.QueueConsumeRequest{Queue: "orders", Consumer: "c1"}.Encode())
	if status != proto.StatusOK {
		t.Fatalf("consume: status=%v", status)
	}
	first, err := proto.DecodeQueueConsumeResponse(body)
	if err != nil {
		t.Fatalf("decode first: %v", err)
	}
	status, body = send(proto.OpQueueConsume,
		proto.QueueConsumeRequest{Queue: "orders", Consumer: "c2"}.Encode())
	if status != proto.StatusOK {
		t.Fatalf("consume c2: status=%v", status)
	}
	second, err := proto.DecodeQueueConsumeResponse(body)
	if err != nil {
		t.Fatalf("decode second: %v", err)
	}

	// Assert
	if !first.HasMessage {
		t.Fatal("first consume returned no message")
	}
	if first.MessageGroup != "a" {
		t.Errorf("first.MessageGroup = %q, want %q (trailer not carried over the wire)", first.MessageGroup, "a")
	}
	if second.HasMessage {
		t.Errorf("second consumer got %q over the wire; the group must stay blocked", second.Record.Value)
	}
}

// TestQueueGroup_NetTransport_StampsHeader covers the one link the two
// tests above miss: the net transport must translate
// sdk.WithMessageGroup into the reserved header itself. The wire test
// stamps that header by hand, and the in-process test never needs it,
// so without this test a broken StampPublishOptions would ship green.
func TestQueueGroup_NetTransport_StampsHeader(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	tr, err := holocronnet.Dial(addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer tr.Close()
	qc, err := sdk.NewQueueClient(tr, "orders", "c1")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "orders"}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Act — the SDK option is the only thing carrying the group.
	for _, v := range []string{"a1", "a2"} {
		if err := qc.Publish(ctx, proto.Record{Value: []byte(v)}, sdk.WithMessageGroup("a")); err != nil {
			t.Fatalf("Publish(%s): %v", v, err)
		}
	}
	first, err := qc.Consume(ctx)
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}

	// Assert
	if first == nil {
		t.Fatal("Consume returned no delivery")
	}
	if first.MessageGroup != "a" {
		t.Errorf("MessageGroup = %q, want %q (the SDK option did not reach the broker)", first.MessageGroup, "a")
	}
}
