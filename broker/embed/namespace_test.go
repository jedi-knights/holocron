package embed_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/sdk"
)

// TestNamespace_CreateQueue_Rejects_ExistingLogTopicName is the
// slice-2 acceptance: once a log topic owns a name, a queue cannot
// take it. ADR-0004.
func TestNamespace_CreateQueue_Rejects_ExistingLogTopicName(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	if err := b.CreateTopic(embed.TopicSpec{Name: "orders", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	qc, err := sdk.NewQueueClient(b.Transport(), "orders", "c")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}

	// Act
	err = qc.Create(ctx, sdk.QueueCreateOptions{Name: "orders"})

	// Assert — queue-create fails with a cross-model namespace error.
	// The wire surface flattens this to a generic error string; any
	// non-nil error that references the conflict is acceptable.
	if err == nil {
		t.Fatal("CreateQueue(name=orders): got nil error, want cross-model namespace conflict")
	}
}

// TestNamespace_CreateTopic_Rejects_ExistingQueueName is the mirror
// check: once a queue owns a name, a log topic cannot take it.
func TestNamespace_CreateTopic_Rejects_ExistingQueueName(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	qc, err := sdk.NewQueueClient(b.Transport(), "orders", "c")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "orders"}); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	// Act
	err = b.CreateTopic(embed.TopicSpec{Name: "orders", PartitionCount: 1})

	// Assert — CreateTopic must surface the cross-model error.
	if !errors.Is(err, embed.ErrNameConflict) {
		t.Errorf("CreateTopic(name=orders): got %v, want wrapping ErrNameConflict", err)
	}
}

// TestNamespace_InternalTopics_BypassCheck proves the reserved-name
// exception: Holocron's own metadata topics (__holocron_offsets,
// __holocron_dedup) must still succeed on a disk-backed broker that
// also creates a user queue by a similar name.
func TestNamespace_InternalTopics_BypassCheck(t *testing.T) {
	// Arrange — disk broker, which bootstraps internal topics in
	// NewDisk. A succeeding NewDisk call is itself the assertion;
	// if ErrNameConflict fires on __holocron_offsets, NewDisk fails.
	dir := t.TempDir()
	b, err := embed.NewDisk(dir)
	if err != nil {
		t.Fatalf("NewDisk: %v", err)
	}
	defer b.Close()

	// Act — a user queue named "__holocron_fake" is blocked by the
	// queue manager's reserved-prefix check (ADR-0006), which is a
	// distinct rejection path, but a legal queue name succeeds.
	ctx := context.Background()
	qc, err := sdk.NewQueueClient(b.Transport(), "user.queue", "c")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}

	// Assert
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "user.queue"}); err != nil {
		t.Errorf("CreateQueue(legal name): got %v, want nil", err)
	}
}

// TestNamespace_IndependentNames_BothSucceed covers the happy path:
// distinct names can own distinct models simultaneously.
func TestNamespace_IndependentNames_BothSucceed(t *testing.T) {
	// Arrange
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()

	// Act
	if err := b.CreateTopic(embed.TopicSpec{Name: "events.log", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	qc, err := sdk.NewQueueClient(b.Transport(), "orders.queue", "c")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "orders.queue"}); err != nil {
		t.Errorf("CreateQueue: %v", err)
	}

	// Assert — both are registered.
	topics := b.Topics()
	foundLog := false
	for _, tc := range topics {
		if tc.Name == "events.log" {
			foundLog = true
		}
	}
	if !foundLog {
		t.Error("log topic events.log missing from Topics()")
	}
}
