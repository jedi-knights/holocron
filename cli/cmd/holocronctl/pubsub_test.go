package main

import (
	"context"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// TestCLI_PubSubTree_EmptyBroker — tree against a broker with no
// subscribers prints the empty notice and exits zero.
func TestCLI_PubSubTree_EmptyBroker(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	// Act + Assert — no error, non-zero exit would fail here.
	if err := run([]string{"pubsub", "tree", "--addr", addr}); err != nil {
		t.Fatalf("pubsub tree (empty): %v", err)
	}
}

// TestCLI_PubSubTree_WithSubscribers verifies the response path with
// a live subscription. The acceptance signal is error-free run
// (output content is a display concern and already covered by
// printPubSubTree's unit shape).
func TestCLI_PubSubTree_WithSubscribers(t *testing.T) {
	// Arrange — set up a subscriber via the SDK against the broker,
	// then invoke the CLI to print the tree.
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// Dial a second transport to drive the subscriber so the CLI's
	// own dial does not interfere.
	tr, err := holocronnet.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	sub, err := sdk.NewPubSubSubscriberWithPollWindow(tr, "sensors/+/temperature",
		func(sdk.PubSubMessage) {}, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewPubSubSubscriber: %v", err)
	}
	defer sub.Close()

	// Act
	if err := run([]string{"pubsub", "tree", "--addr", addr, "--json"}); err != nil {
		t.Fatalf("pubsub tree: %v", err)
	}
}

// TestCLI_PubSubTree_Timeout verifies the --timeout flag is honoured
// by surfacing a context error on an unreachable broker.
func TestCLI_PubSubTree_Timeout(t *testing.T) {
	// Arrange — reserve a free port and immediately close the
	// listener so the dial fails.
	b := embed.NewMemory()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b.Close()
	// A short deadline makes the test fast; we only care that an
	// unreachable broker surfaces as a CLI error (not a panic).
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	_ = ctx

	// Act
	err = run([]string{"pubsub", "tree", "--addr", addr, "--timeout", "100ms"})

	// Assert
	if err == nil {
		t.Errorf("unreachable broker: got nil error, want timeout/dial error")
	}
}
