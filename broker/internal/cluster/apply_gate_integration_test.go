package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/proto"
)

// Integration coverage of the stage-9 cluster wiring: the FSM is
// wrapped in an ApplyGate, and StartSync/FinishSync visibly affect
// what reaches the local store on a real Raft node.

func TestCluster_ApplyGate_BuffersAppendsDuringSync(t *testing.T) {
	// Arrange: three-node cluster with a topic.
	nodes := startCluster(t, 3)
	for _, n := range nodes {
		if err := n.cluster.WaitForLeader(5 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
	ldr := leader(t, nodes, 5*time.Second)
	if _, err := ldr.cluster.Apply(context.Background(), EncodeCreateTopic(CreateTopicCommand{
		Name:           "events",
		PartitionCount: 1,
	})); err != nil {
		t.Fatal(err)
	}
	// Pick a follower and wait for the CreateTopic Apply to propagate
	// — otherwise StartSync will also buffer that command and skew
	// the assertion on buffered count.
	var follower *node
	for _, n := range nodes {
		if n != ldr {
			follower = n
			break
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := follower.regsity.Get("events"); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := follower.regsity.Get("events"); err != nil {
		t.Fatalf("follower never saw CreateTopic apply: %v", err)
	}
	follower.cluster.StartSync()

	// Act: leader submits an append. Majority-quorum (leader +
	// the other follower) commits it — our chosen follower
	// buffers it in the gate rather than applying to its store.
	if _, err := ldr.cluster.Apply(context.Background(), EncodeAppend(AppendCommand{
		Topic:     "events",
		Partition: 0,
		Offset:    OffsetUnstamped,
		Record:    proto.Record{Key: []byte("k"), Value: []byte("v")},
	})); err != nil {
		t.Fatalf("leader Apply: %v", err)
	}

	// Assert: give Raft a beat to deliver the entry to the follower,
	// then check the gate buffered rather than applied.
	time.Sleep(200 * time.Millisecond)
	pref := proto.PartitionRef{Topic: "events", Index: 0}
	hw, err := follower.store.HighWater(context.Background(), pref)
	if err != nil {
		t.Fatalf("follower HighWater: %v", err)
	}
	if hw != 0 {
		t.Errorf("follower HighWater during sync: got %d, want 0 (append must be buffered)", hw)
	}
	if n := follower.cluster.gate.Buffered(); n != 1 {
		t.Errorf("gate buffered count: got %d, want 1", n)
	}

	// Act: finish sync. The buffered command drains into the FSM,
	// and the follower's store catches up.
	if err := follower.cluster.FinishSync(); err != nil {
		t.Fatalf("FinishSync: %v", err)
	}

	// Assert
	hw, err = follower.store.HighWater(context.Background(), pref)
	if err != nil {
		t.Fatalf("follower HighWater after FinishSync: %v", err)
	}
	if hw != 1 {
		t.Errorf("follower HighWater after drain: got %d, want 1", hw)
	}
	if n := follower.cluster.gate.Buffered(); n != 0 {
		t.Errorf("gate buffered count after drain: got %d, want 0", n)
	}
}
