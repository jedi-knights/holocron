package embed_test

import (
	"context"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/sdk"
	sdknet "github.com/jedi-knights/holocron/sdk/net"
)

// bindingFanOutQueues are the three destinations the fan-out tests
// bind, mirroring a realistic SNS-to-SQS topology.
var bindingFanOutQueues = []string{"billing", "shipping", "analytics"}

// drainQueue consumes and acks every pending message on one queue,
// returning the values in delivery order.
func drainQueue(t *testing.T, tr sdk.Transport, queue string) []string {
	t.Helper()
	ctx := context.Background()
	qc, err := sdk.NewQueueClient(tr, queue, "drain")
	if err != nil {
		t.Fatalf("NewQueueClient(%q): %v", queue, err)
	}
	var got []string
	// Bounded: no test here publishes more than this.
	const maxDrain = 50
	for range maxDrain {
		d, err := qc.Consume(ctx)
		if err != nil {
			t.Fatalf("Consume(%q): %v", queue, err)
		}
		if d == nil {
			break
		}
		got = append(got, string(d.Record.Value))
		if err := qc.Ack(ctx, d.ID); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
	return got
}

// TestQueueBinding_EndToEnd_FanOutInProcess is the public-surface
// acceptance test for ADR-0008: one pub/sub publish reaches every
// durable queue whose binding matches, each with its own ackable copy.
// This is the SNS-to-SQS topology expressed in Holocron primitives.
func TestQueueBinding_EndToEnd_FanOutInProcess(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	tr := b.Transport()
	bc, err := sdk.NewBindingClient(tr)
	if err != nil {
		t.Fatalf("NewBindingClient: %v", err)
	}
	for _, q := range bindingFanOutQueues {
		qc, qerr := sdk.NewQueueClient(tr, q, "c")
		if qerr != nil {
			t.Fatalf("NewQueueClient(%q): %v", q, qerr)
		}
		if qerr := qc.Create(ctx, sdk.QueueCreateOptions{Name: q}); qerr != nil {
			t.Fatalf("Create(%q): %v", q, qerr)
		}
		if berr := bc.Bind(ctx, q, "orders/created", sdk.BindingDirect); berr != nil {
			t.Fatalf("Bind(%q): %v", q, berr)
		}
	}

	// Act — a single publish.
	pub, ok := tr.(sdk.PubSubTransport)
	if !ok {
		t.Fatal("transport does not implement sdk.PubSubTransport")
	}
	if _, err := pub.PubSubPublish(ctx, "orders/created", []byte("order-42")); err != nil {
		t.Fatalf("PubSubPublish: %v", err)
	}

	// Assert — every bound queue got its own copy.
	for _, q := range bindingFanOutQueues {
		got := drainQueue(t, tr, q)
		if len(got) != 1 || got[0] != "order-42" {
			t.Errorf("queue %q: got %v, want [order-42]", q, got)
		}
	}
}

// TestQueueBinding_EndToEnd_OverNetworkTransport proves the three
// binding opcodes traverse the real wire, not just the in-process
// shortcut — the deployment shape that actually matters.
func TestQueueBinding_EndToEnd_OverNetworkTransport(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	tr, err := sdknet.Dial(addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer tr.Close()

	qc, err := sdk.NewQueueClient(tr, "billing", "c")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "billing"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	bc, err := sdk.NewBindingClient(tr)
	if err != nil {
		t.Fatalf("NewBindingClient: %v", err)
	}

	// Act
	if err := bc.Bind(ctx, "billing", "orders/+", sdk.BindingTopic); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	got, err := bc.Bindings(ctx)
	if err != nil {
		t.Fatalf("Bindings: %v", err)
	}

	// Assert — the binding round-tripped over the wire with its kind.
	if len(got) != 1 {
		t.Fatalf("Bindings: got %d, want 1: %+v", len(got), got)
	}
	if got[0].Queue != "billing" || got[0].Pattern != "orders/+" || got[0].Kind != sdk.BindingTopic {
		t.Errorf("Bindings[0]: got %+v, want billing/orders/+ topic", got[0])
	}

	// ...and a wildcard publish actually lands in the queue.
	pub, ok := sdk.Transport(tr).(sdk.PubSubTransport)
	if !ok {
		t.Fatal("network transport does not implement sdk.PubSubTransport")
	}
	if _, err := pub.PubSubPublish(ctx, "orders/shipped", []byte("shipped-1")); err != nil {
		t.Fatalf("PubSubPublish: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	var delivered []string
	for time.Now().Before(deadline) {
		if delivered = drainQueue(t, tr, "billing"); len(delivered) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(delivered) != 1 || delivered[0] != "shipped-1" {
		t.Errorf("queue billing: got %v, want [shipped-1]", delivered)
	}
}

// TestQueueBinding_EndToEnd_UnbindStopsFanOut proves unbind detaches
// over the public surface.
func TestQueueBinding_EndToEnd_UnbindStopsFanOut(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	tr := b.Transport()
	qc, err := sdk.NewQueueClient(tr, "billing", "c")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "billing"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	bc, err := sdk.NewBindingClient(tr)
	if err != nil {
		t.Fatalf("NewBindingClient: %v", err)
	}
	if err := bc.Bind(ctx, "billing", "orders/created", sdk.BindingDirect); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	pub, ok := tr.(sdk.PubSubTransport)
	if !ok {
		t.Fatal("transport does not implement sdk.PubSubTransport")
	}

	// Act
	if err := bc.Unbind(ctx, "billing", "orders/created"); err != nil {
		t.Fatalf("Unbind: %v", err)
	}
	if _, err := pub.PubSubPublish(ctx, "orders/created", []byte("after-unbind")); err != nil {
		t.Fatalf("PubSubPublish: %v", err)
	}

	// Assert
	if got := drainQueue(t, tr, "billing"); len(got) != 0 {
		t.Errorf("after Unbind: got %v, want nothing", got)
	}
	if got, err := bc.Bindings(ctx); err != nil || len(got) != 0 {
		t.Errorf("Bindings after Unbind: got %+v err=%v, want empty", got, err)
	}
}
