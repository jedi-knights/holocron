package groups_test

import (
	"sync"
	"testing"

	"github.com/jedi-knights/holocron/broker/internal/groups"
)

// rebalanceLog records observer callbacks. Guarded because the observer
// fires on whatever goroutine performed the Join, and a test with
// concurrent joiners would otherwise race the slice.
type rebalanceLog struct {
	mu      sync.Mutex
	entries []rebalanceEntry
}

type rebalanceEntry struct {
	group      string
	generation int32
	members    int
}

func (l *rebalanceLog) observe(group string, generation int32, members int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, rebalanceEntry{group, generation, members})
}

func (l *rebalanceLog) snapshot() []rebalanceEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]rebalanceEntry(nil), l.entries...)
}

func newObservedManager(t *testing.T) (*groups.Manager, *rebalanceLog) {
	t.Helper()
	log := &rebalanceLog{}
	m := groups.NewManager(
		groups.NewMemoryOffsetStore(),
		func(topic string) (int32, error) { return 2, nil },
		groups.WithRebalanceObserver(log.observe),
	)
	return m, log
}

func TestRebalanceObserverFiresOncePerGenerationChange(t *testing.T) {
	// Arrange
	m, log := newObservedManager(t)

	// Act — one member joins, then a second.
	if _, err := m.Join("g", "member-a", []string{"orders"}); err != nil {
		t.Fatalf("join a: %v", err)
	}
	if _, err := m.Join("g", "member-b", []string{"orders"}); err != nil {
		t.Fatalf("join b: %v", err)
	}

	// Assert
	got := log.snapshot()
	want := []rebalanceEntry{
		{group: "g", generation: 1, members: 1},
		{group: "g", generation: 2, members: 2},
	}
	if len(got) != len(want) {
		t.Fatalf("observed %d rebalances, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("rebalance %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// TestRebalanceObserverIsSilentOnANoOpRejoin pins the other half of the
// skip-rebalance rule. A returning member with the same ID and the same
// topic set does not bump the generation, so it must not emit an event
// either — a sticky restart is advertised as free, and a watcher that
// sees a rebalance frame will go re-read assignments that did not move.
func TestRebalanceObserverIsSilentOnANoOpRejoin(t *testing.T) {
	// Arrange
	m, log := newObservedManager(t)
	first, err := m.Join("g", "", []string{"orders"})
	if err != nil {
		t.Fatalf("initial join: %v", err)
	}
	if n := len(log.snapshot()); n != 1 {
		t.Fatalf("initial join observed %d rebalances, want 1", n)
	}

	// Act — the same member, the same topics, nothing stale.
	again, err := m.Join("g", first.MemberID, []string{"orders"})
	if err != nil {
		t.Fatalf("rejoin: %v", err)
	}

	// Assert — the generation did not move, and neither did the
	// observer.
	if again.Generation != first.Generation {
		t.Fatalf("generation moved %d -> %d on a no-op rejoin",
			first.Generation, again.Generation)
	}
	if got := log.snapshot(); len(got) != 1 {
		t.Errorf("no-op rejoin emitted a rebalance: %+v", got)
	}
}

func TestRebalanceObserverFiresWhenTheTopicSetGrows(t *testing.T) {
	// A returning member that subscribes to more topics does trigger a
	// rebalance, so it must emit — this is the case the no-op test
	// must not accidentally cover.
	// Arrange
	m, log := newObservedManager(t)
	first, err := m.Join("g", "", []string{"orders"})
	if err != nil {
		t.Fatalf("initial join: %v", err)
	}

	// Act
	again, err := m.Join("g", first.MemberID, []string{"orders", "shipments"})
	if err != nil {
		t.Fatalf("rejoin: %v", err)
	}

	// Assert
	if again.Generation == first.Generation {
		t.Fatalf("generation did not move when the topic set grew")
	}
	got := log.snapshot()
	if len(got) != 2 {
		t.Fatalf("observed %d rebalances, want 2: %+v", len(got), got)
	}
	if got[1].generation != again.Generation {
		t.Errorf("observed generation %d, want %d", got[1].generation, again.Generation)
	}
}

func TestManagerWithoutObserverStillRebalances(t *testing.T) {
	// The observer is optional; a nil one must not be called.
	// Arrange
	m := groups.NewManager(
		groups.NewMemoryOffsetStore(),
		func(topic string) (int32, error) { return 1, nil },
	)

	// Act
	res, err := m.Join("g", "", []string{"orders"})

	// Assert
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	if res.Generation != 1 {
		t.Errorf("generation = %d, want 1", res.Generation)
	}
}
