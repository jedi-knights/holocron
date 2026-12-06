package embed_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
)

// dialWire opens a raw TCP + handshake connection to the broker so
// pubsub-level tests can drive the wire protocol directly without a
// client SDK (which arrives in M2 slice 5). Returns the connection
// and a per-call sendReq helper.
func dialWire(t *testing.T, addr string) (net.Conn, func(proto.OpCode, []byte) (proto.Status, []byte)) {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	// Handshake: version byte + credential-kind + empty credential.
	hs := proto.HandshakeRequest{Version: proto.WireVersion, CredentialKind: proto.CredentialNone, Credential: nil}
	if err := proto.WriteFrame(c, proto.OpHandshake, 0, hs.Encode()); err != nil {
		t.Fatalf("handshake write: %v", err)
	}
	_, _, body, err := proto.ReadFrame(c)
	if err != nil {
		t.Fatalf("handshake read: %v", err)
	}
	if _, err := proto.ParseResponsePayload(body); err != nil {
		t.Fatalf("handshake parse: %v", err)
	}

	var nextID uint32
	send := func(op proto.OpCode, payload []byte) (proto.Status, []byte) {
		nextID++
		if err := proto.WriteFrame(c, op, nextID, payload); err != nil {
			t.Fatalf("send %v: %v", op, err)
		}
		_, _, respBody, err := proto.ReadFrame(c)
		if err != nil {
			t.Fatalf("recv %v: %v", op, err)
		}
		rest, perr := proto.ParseResponsePayload(respBody)
		if perr != nil {
			var pe *proto.ProtocolError
			if ok := errorsAs(perr, &pe); ok {
				return pe.Status, nil
			}
			t.Fatalf("response %v: unexpected error: %v", op, perr)
		}
		return proto.StatusOK, rest
	}
	return c, send
}

// errorsAs is a helper for the As check without importing errors in
// this test file more than once.
func errorsAs(err error, target any) bool {
	if pe, ok := err.(*proto.ProtocolError); ok {
		if dst, ok := target.(**proto.ProtocolError); ok {
			*dst = pe
			return true
		}
	}
	return false
}

// TestPubSub_PublishFanout is the slice-4 acceptance: a Publish
// delivers to every subscriber whose filter matches, at a count
// visible in the publish response.
func TestPubSub_PublishFanout(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	// Set up two subscribers on filters that both match topic
	// "sensors/room/temperature".
	subA, sendA := dialWire(t, addr)
	defer subA.Close()
	subB, sendB := dialWire(t, addr)
	defer subB.Close()

	// Subscribe both; MaxWaitMs=0 so the initial subscribe returns
	// immediately with no messages (the publish hasn't happened yet).
	status, _ := sendA(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 1, MaxWaitMs: 0, Filter: "sensors/+/temperature",
	}.Encode())
	if status != proto.StatusOK {
		t.Fatalf("subscribe A: status=%v", status)
	}
	status, _ = sendB(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 1, MaxWaitMs: 0, Filter: "#",
	}.Encode())
	if status != proto.StatusOK {
		t.Fatalf("subscribe B: status=%v", status)
	}

	// Publisher on a third conn.
	pub, sendPub := dialWire(t, addr)
	defer pub.Close()
	status, respBody := sendPub(proto.OpPubSubPublish, proto.PubSubPublishRequest{
		Topic:   "sensors/room/temperature",
		Payload: []byte("23C"),
	}.Encode())
	if status != proto.StatusOK {
		t.Fatalf("publish: status=%v", status)
	}
	resp, err := proto.DecodePubSubPublishResponse(respBody)
	if err != nil {
		t.Fatalf("decode publish response: %v", err)
	}
	if resp.Delivered != 2 {
		t.Errorf("delivered: got %d, want 2", resp.Delivered)
	}

	// Act — poll both subscribers (MaxWaitMs=500 so a slow runner
	// doesn't false-fail if the publish is still in-flight).
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = ctx
	_, bodyA := sendA(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 1, MaxWaitMs: 500, Filter: "sensors/+/temperature",
	}.Encode())
	_, bodyB := sendB(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 1, MaxWaitMs: 500, Filter: "#",
	}.Encode())

	// Assert — each subscriber has the message.
	respA, err := proto.DecodePubSubSubscribeResponse(bodyA)
	if err != nil {
		t.Fatalf("decode A: %v", err)
	}
	if len(respA.Messages) != 1 || string(respA.Messages[0].Payload) != "23C" {
		t.Errorf("subscriber A messages: got %+v, want one message \"23C\"", respA.Messages)
	}
	respB, err := proto.DecodePubSubSubscribeResponse(bodyB)
	if err != nil {
		t.Fatalf("decode B: %v", err)
	}
	if len(respB.Messages) != 1 || string(respB.Messages[0].Payload) != "23C" {
		t.Errorf("subscriber B messages: got %+v, want one message \"23C\"", respB.Messages)
	}
}

// TestPubSub_Unsubscribe_StopsDelivery verifies the lifecycle: after
// Unsubscribe, subsequent publishes do not deliver to that subscriber.
func TestPubSub_Unsubscribe_StopsDelivery(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sub, sendSub := dialWire(t, addr)
	defer sub.Close()
	pub, sendPub := dialWire(t, addr)
	defer pub.Close()

	// Subscribe + first publish lands in the buffer.
	sendSub(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 1, MaxWaitMs: 0, Filter: "t/#",
	}.Encode())
	sendPub(proto.OpPubSubPublish, proto.PubSubPublishRequest{Topic: "t/a", Payload: []byte("1")}.Encode())

	// Act — unsubscribe.
	status, _ := sendSub(proto.OpPubSubUnsubscribe, proto.PubSubUnsubscribeRequest{SubscriptionID: 1}.Encode())
	if status != proto.StatusOK {
		t.Fatalf("unsubscribe: status=%v", status)
	}

	// Publish again.
	_, body := sendPub(proto.OpPubSubPublish, proto.PubSubPublishRequest{Topic: "t/b", Payload: []byte("2")}.Encode())
	resp, err := proto.DecodePubSubPublishResponse(body)
	if err != nil {
		t.Fatal(err)
	}

	// Assert — second publish delivers to zero subscribers.
	if resp.Delivered != 0 {
		t.Errorf("post-unsubscribe delivered: got %d, want 0", resp.Delivered)
	}
}

// TestPubSub_LongPoll_WaitsForMessage confirms the long-poll
// semantic: Subscribe with MaxWaitMs > 0 holds the response until a
// message arrives, then returns it.
func TestPubSub_LongPoll_WaitsForMessage(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sub, sendSub := dialWire(t, addr)
	defer sub.Close()
	pub, sendPub := dialWire(t, addr)
	defer pub.Close()

	// Register the subscription with MaxWaitMs=0 so the registration
	// returns immediately before the publisher fires.
	sendSub(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 1, MaxWaitMs: 0, Filter: "news",
	}.Encode())

	// Fire the publish on a goroutine after a short delay so the
	// long-poll Subscribe has time to arm.
	done := make(chan struct{})
	go func() {
		time.Sleep(50 * time.Millisecond)
		sendPub(proto.OpPubSubPublish, proto.PubSubPublishRequest{Topic: "news", Payload: []byte("hello")}.Encode())
		close(done)
	}()

	// Act — long-poll Subscribe waits for the delayed publish.
	start := time.Now()
	_, body := sendSub(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 1, MaxWaitMs: 2000, Filter: "news",
	}.Encode())
	elapsed := time.Since(start)
	<-done

	// Assert — the response contains the message and the wait took
	// at least the publish delay but well under the max-wait.
	resp, err := proto.DecodePubSubSubscribeResponse(body)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Messages) != 1 {
		t.Fatalf("messages: got %d, want 1", len(resp.Messages))
	}
	if string(resp.Messages[0].Payload) != "hello" {
		t.Errorf("payload: got %q, want %q", resp.Messages[0].Payload, "hello")
	}
	if elapsed < 30*time.Millisecond {
		t.Errorf("long-poll returned too quickly: %v", elapsed)
	}
	if elapsed > 1500*time.Millisecond {
		t.Errorf("long-poll hit near max-wait: %v (publish was 50ms delay)", elapsed)
	}
}

// TestPubSub_EmptyLongPoll_TimesOut verifies the no-match path: a
// long-poll with no matching publish returns an empty response after
// MaxWaitMs.
func TestPubSub_EmptyLongPoll_TimesOut(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sub, sendSub := dialWire(t, addr)
	defer sub.Close()

	// Act
	start := time.Now()
	_, body := sendSub(proto.OpPubSubSubscribe, proto.PubSubSubscribeRequest{
		SubscriptionID: 1, MaxWaitMs: 100, Filter: "nothing",
	}.Encode())
	elapsed := time.Since(start)

	// Assert
	resp, err := proto.DecodePubSubSubscribeResponse(body)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Messages) != 0 {
		t.Errorf("messages: got %+v, want empty", resp.Messages)
	}
	if elapsed < 80*time.Millisecond {
		t.Errorf("timeout triggered too fast: %v (want ~100ms)", elapsed)
	}
}
