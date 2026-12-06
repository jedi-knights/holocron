package embed_test

import (
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
)

// TestPubSub_QoS1_DurableBufferSurvivesDisconnect is the slice-3
// acceptance: a subscription registered with a SessionID keeps its
// buffer intact across a disconnect so a reconnecting client can
// resume delivery of every message published in between.
//
// Flow:
//  1. Conn A subscribes with SessionID "s1" / SubscriptionID 1.
//  2. Conn A closes (abandoning the subscription entry — no Unsubscribe).
//  3. A publisher fans one message out to filter "orders/#".
//  4. Conn B subscribes with the same (SessionID, SubscriptionID).
//  5. Conn B's response carries the message published while nobody
//     was attached.
func TestPubSub_QoS1_DurableBufferSurvivesDisconnect(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	// Act — first connection registers the QoS 1 subscription, then
	// drops its socket without unsubscribing.
	connA, sendA := dialWire(t, addr)
	status, _ := sendA(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 1,
		MaxWaitMs:      0,
		Filter:         "orders/#",
		SessionID:      "s1",
	}.Encode())
	if status != proto.StatusOK {
		t.Fatalf("subscribe A: status=%v", status)
	}
	if err := connA.Close(); err != nil {
		t.Fatalf("close A: %v", err)
	}
	// Give the server a moment to notice the disconnect + mark the
	// subscriber as detached.
	time.Sleep(50 * time.Millisecond)

	// A publisher delivers one message while no conn holds the session.
	pub, sendPub := dialWire(t, addr)
	defer pub.Close()
	status, _ = sendPub(proto.OpPubSubPublish, proto.PubSubPublishRequest{
		Topic:   "orders/created",
		Payload: []byte("order-42"),
	}.Encode())
	if status != proto.StatusOK {
		t.Fatalf("publish: status=%v", status)
	}

	// Second connection resumes the session + subscription — it should
	// find the buffered message waiting.
	connB, sendB := dialWire(t, addr)
	defer connB.Close()
	_, body := sendB(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 1,
		MaxWaitMs:      500,
		Filter:         "orders/#",
		SessionID:      "s1",
	}.Encode())

	// Assert
	resp, err := proto.DecodePubSubSubscribeResponse(body)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Messages) != 1 {
		t.Fatalf("messages: got %d, want 1 (buffered across disconnect)", len(resp.Messages))
	}
	if got := string(resp.Messages[0].Payload); got != "order-42" {
		t.Errorf("payload: got %q, want %q", got, "order-42")
	}
	if got := resp.Messages[0].Topic; got != "orders/created" {
		t.Errorf("topic: got %q, want %q", got, "orders/created")
	}
}

// TestPubSub_QoS1_SeparateSessionsAreIsolated confirms the session
// key truly scopes the durable buffer: two subscribers with the same
// SubscriptionID but different SessionIDs each receive their own copy
// of a matching publish.
func TestPubSub_QoS1_SeparateSessionsAreIsolated(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	subA, sendA := dialWire(t, addr)
	defer subA.Close()
	subB, sendB := dialWire(t, addr)
	defer subB.Close()
	pub, sendPub := dialWire(t, addr)
	defer pub.Close()

	// Two sessions on the same filter + subscription id.
	status, _ := sendA(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 1, Filter: "events", SessionID: "alpha",
	}.Encode())
	if status != proto.StatusOK {
		t.Fatalf("subscribe alpha: status=%v", status)
	}
	status, _ = sendB(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 1, Filter: "events", SessionID: "beta",
	}.Encode())
	if status != proto.StatusOK {
		t.Fatalf("subscribe beta: status=%v", status)
	}

	// Act
	_, respBody := sendPub(proto.OpPubSubPublish, proto.PubSubPublishRequest{
		Topic: "events", Payload: []byte("hi"),
	}.Encode())
	pr, err := proto.DecodePubSubPublishResponse(respBody)
	if err != nil {
		t.Fatalf("decode publish: %v", err)
	}
	if pr.Delivered != 2 {
		t.Fatalf("delivered: got %d, want 2 (one per session)", pr.Delivered)
	}

	// Assert — each session drains independently.
	_, bodyA := sendA(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 1, MaxWaitMs: 500, Filter: "events", SessionID: "alpha",
	}.Encode())
	_, bodyB := sendB(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 1, MaxWaitMs: 500, Filter: "events", SessionID: "beta",
	}.Encode())
	for _, pair := range []struct {
		name string
		body []byte
	}{{"alpha", bodyA}, {"beta", bodyB}} {
		rr, err := proto.DecodePubSubSubscribeResponse(pair.body)
		if err != nil {
			t.Fatalf("decode %s: %v", pair.name, err)
		}
		if len(rr.Messages) != 1 || string(rr.Messages[0].Payload) != "hi" {
			t.Errorf("%s messages: got %+v, want one \"hi\"", pair.name, rr.Messages)
		}
	}
}

// TestPubSub_QoS1_UnsubscribeTearsDownDurableBuffer verifies the
// explicit teardown path: Unsubscribe with the same (SessionID,
// SubscriptionID) removes the durable entry so a later publish does
// not deliver to it.
func TestPubSub_QoS1_UnsubscribeTearsDownDurableBuffer(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	sub, sendSub := dialWire(t, addr)
	defer sub.Close()
	pub, sendPub := dialWire(t, addr)
	defer pub.Close()

	status, _ := sendSub(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 7, Filter: "logs/#", SessionID: "sess",
	}.Encode())
	if status != proto.StatusOK {
		t.Fatalf("subscribe: status=%v", status)
	}

	// Act — unsubscribe through the same session key.
	status, _ = sendSub(proto.OpPubSubUnsubscribe, proto.PubSubUnsubscribeRequest{
		SubscriptionID: 7, SessionID: "sess",
	}.Encode())
	if status != proto.StatusOK {
		t.Fatalf("unsubscribe: status=%v", status)
	}

	// Publish after teardown.
	_, body := sendPub(proto.OpPubSubPublish, proto.PubSubPublishRequest{
		Topic: "logs/x", Payload: []byte("1"),
	}.Encode())
	resp, err := proto.DecodePubSubPublishResponse(body)
	if err != nil {
		t.Fatalf("decode publish: %v", err)
	}

	// Assert — no one received the publish.
	if resp.Delivered != 0 {
		t.Errorf("post-unsubscribe delivered: got %d, want 0", resp.Delivered)
	}
}
