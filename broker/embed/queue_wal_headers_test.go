package embed_test

import (
	"context"
	"testing"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// TestQueueHeaders_SurviveBrokerRestart is the public-surface
// acceptance test for the fix: a durable queue used to drop every
// record header on recovery, so a restart was silent data loss no
// error surfaced and no publisher could detect. Exercised through
// embed + the SDK rather than the queue package so it covers the
// whole path a real deployment uses.
func TestQueueHeaders_SurviveBrokerRestart(t *testing.T) {
	// Arrange
	ctx := context.Background()
	dir := t.TempDir()
	b, err := embed.NewDisk(dir)
	if err != nil {
		t.Fatalf("NewDisk: %v", err)
	}
	qc, err := sdk.NewQueueClient(b.Transport(), "orders", "c1")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "orders"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	want := []proto.Header{
		{Key: "x-trace-id", Value: []byte("abc123")},
		{Key: "content-type", Value: []byte("application/json")},
	}
	if err := qc.Publish(ctx, proto.Record{Value: []byte("body"), Headers: want}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	b.Close()

	// Act — reopen the same data directory.
	b2, err := embed.NewDisk(dir)
	if err != nil {
		t.Fatalf("NewDisk (reopen): %v", err)
	}
	defer b2.Close()
	qc2, err := sdk.NewQueueClient(b2.Transport(), "orders", "c2")
	if err != nil {
		t.Fatalf("NewQueueClient (reopen): %v", err)
	}
	d, err := qc2.Consume(ctx)

	// Assert
	if err != nil {
		t.Fatalf("Consume after restart: %v", err)
	}
	if d == nil {
		t.Fatal("Consume after restart returned no delivery")
	}
	if len(d.Record.Headers) != len(want) {
		t.Fatalf("Headers after restart: got %v, want %v", d.Record.Headers, want)
	}
	for i, h := range want {
		if d.Record.Headers[i].Key != h.Key || string(d.Record.Headers[i].Value) != string(h.Value) {
			t.Errorf("Headers[%d]: got {%s %s}, want {%s %s}",
				i, d.Record.Headers[i].Key, d.Record.Headers[i].Value, h.Key, h.Value)
		}
	}
}
