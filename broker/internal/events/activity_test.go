package events_test

import (
	"sort"
	"sync"
	"testing"

	"github.com/jedi-knights/holocron/broker/internal/events"
)

func TestActivityTracker_SnapshotAndResetIncludesOnlyActiveTopics(t *testing.T) {
	// Arrange
	tr := events.NewActivityTracker()
	tr.IncProduce("orders", 100)
	tr.IncProduce("orders", 50)
	tr.IncConsume("orders", 2, 150)
	tr.IncProduce("events", 1000)
	// Touch a topic but reset without producing/consuming — would
	// not appear because counters are zero.

	// Act
	snap := tr.SnapshotAndReset()
	sort.Slice(snap, func(i, j int) bool { return snap[i].Topic < snap[j].Topic })

	// Assert
	if len(snap) != 2 {
		t.Fatalf("got %d samples, want 2: %+v", len(snap), snap)
	}
	if snap[0].Topic != "events" || snap[0].RecordsProduced != 1 || snap[0].BytesProduced != 1000 {
		t.Errorf("events sample: %+v", snap[0])
	}
	if snap[1].Topic != "orders" {
		t.Errorf("orders sample topic: %q", snap[1].Topic)
	}
	if snap[1].RecordsProduced != 2 || snap[1].BytesProduced != 150 {
		t.Errorf("orders produced: records=%d bytes=%d", snap[1].RecordsProduced, snap[1].BytesProduced)
	}
	if snap[1].RecordsConsumed != 2 || snap[1].BytesConsumed != 150 {
		t.Errorf("orders consumed: records=%d bytes=%d", snap[1].RecordsConsumed, snap[1].BytesConsumed)
	}

	// Second snapshot after reset — no activity since, must be empty.
	if again := tr.SnapshotAndReset(); len(again) != 0 {
		t.Errorf("second snapshot after reset: got %d samples, want 0", len(again))
	}
}

func TestActivityTracker_NilReceiverIsSafe(t *testing.T) {
	var tr *events.ActivityTracker
	tr.IncProduce("x", 10)    // must not panic
	tr.IncConsume("x", 1, 10) // must not panic
	if got := tr.SnapshotAndReset(); got != nil {
		t.Errorf("nil tracker SnapshotAndReset: got %v, want nil", got)
	}
}

func TestActivityTracker_IgnoresEmptyTopicOrZeroCount(t *testing.T) {
	tr := events.NewActivityTracker()
	tr.IncProduce("", 10)
	tr.IncConsume("", 0, 0)
	tr.IncConsume("x", 0, 10) // zero count on consume ignored
	if got := tr.SnapshotAndReset(); len(got) != 0 {
		t.Errorf("expected empty snapshot, got %+v", got)
	}
}

func TestActivityTracker_ConcurrentIncrements(t *testing.T) {
	// Stress the mutex under -race: many goroutines increment the
	// same topics concurrently while snapshots run in parallel.
	// Totals across all snapshots must match the total number of
	// increments.
	tr := events.NewActivityTracker()
	const goroutines = 8
	const iterations = 500

	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				tr.IncProduce("hot", 10)
				tr.IncConsume("hot", 1, 10)
			}
		}()
	}

	// Concurrent snapshots — each steals some events from the
	// counters; accumulate them.
	snapshotsDone := make(chan struct{})
	var snapSum events.ActivitySample
	var snapMu sync.Mutex
	go func() {
		defer close(snapshotsDone)
		for i := 0; i < 20; i++ {
			samples := tr.SnapshotAndReset()
			snapMu.Lock()
			for _, s := range samples {
				snapSum.RecordsProduced += s.RecordsProduced
				snapSum.RecordsConsumed += s.RecordsConsumed
				snapSum.BytesProduced += s.BytesProduced
				snapSum.BytesConsumed += s.BytesConsumed
			}
			snapMu.Unlock()
		}
	}()
	wg.Wait()
	<-snapshotsDone
	// Drain the last bucket.
	for _, s := range tr.SnapshotAndReset() {
		snapSum.RecordsProduced += s.RecordsProduced
		snapSum.RecordsConsumed += s.RecordsConsumed
		snapSum.BytesProduced += s.BytesProduced
		snapSum.BytesConsumed += s.BytesConsumed
	}

	wantRecords := int64(goroutines * iterations)
	if snapSum.RecordsProduced != wantRecords {
		t.Errorf("RecordsProduced: got %d, want %d", snapSum.RecordsProduced, wantRecords)
	}
	if snapSum.RecordsConsumed != wantRecords {
		t.Errorf("RecordsConsumed: got %d, want %d", snapSum.RecordsConsumed, wantRecords)
	}
}
