package embed_test

import (
	"context"
	"testing"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// Executes the two snippets in docs/ordering.md verbatim so a wrong
// literal in the guide fails the build rather than the reader.
func TestDocSnippets_Ordering(t *testing.T) {
	ctx := context.Background()
	b := embed.NewMemory()
	defer b.Close()
	transport := b.Transport()
	body := []byte("payload")
	if err := b.CreateTopic(embed.TopicSpec{Name: "orders", PartitionCount: 3}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	// --- log tier snippet ---
	p, err := sdk.NewProducer(transport) // DefaultPartitioner hashes the key
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	offset, err := p.Send(ctx, "orders", proto.Record{
		Key:   []byte("cust-7"), // every cust-7 record is ordered
		Value: body,
	})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	t.Logf("log tier offset=%d", offset)

	// --- queue tier snippet ---
	qc, err := sdk.NewQueueClient(transport, "q", "c")
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	if err := qc.Create(ctx, sdk.QueueCreateOptions{Name: "q"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	err = qc.Publish(ctx, proto.Record{Value: body}, sdk.WithMessageGroup("cust-7"))
	if err != nil {
		t.Fatalf("queue Publish: %v", err)
	}
}
