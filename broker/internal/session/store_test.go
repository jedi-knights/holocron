package session_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/session"
)

// fakeClock is a monotonic clock for tests — matches the pattern
// from broker/internal/queue tests.
type fakeClock struct{ nanos atomic.Int64 }

func newFakeClock(start time.Time) *fakeClock {
	c := &fakeClock{}
	c.nanos.Store(start.UnixNano())
	return c
}

func (c *fakeClock) Now() time.Time          { return time.Unix(0, c.nanos.Load()) }
func (c *fakeClock) Advance(d time.Duration) { c.nanos.Add(int64(d)) }

// TestStore_Acquire_RegistersSession is the slice-1 acceptance: a
// fresh Acquire returns a Session with the declared expiry, attached
// to the client.
func TestStore_Acquire_RegistersSession(t *testing.T) {
	// Arrange
	s := session.NewStore()

	// Act
	sess, err := s.Acquire("client-1", 5*time.Second)

	// Assert
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if sess.ClientID != "client-1" {
		t.Errorf("ClientID: got %q, want %q", sess.ClientID, "client-1")
	}
	if sess.ExpiryInterval != 5*time.Second {
		t.Errorf("ExpiryInterval: got %v, want 5s", sess.ExpiryInterval)
	}
	if !sess.ExpiresAt.IsZero() {
		t.Errorf("ExpiresAt: got %v, want zero (attached)", sess.ExpiresAt)
	}
	if !s.IsAttached("client-1") {
		t.Error("IsAttached: got false, want true")
	}
	if got, want := s.Size(), 1; got != want {
		t.Errorf("Size: got %d, want %d", got, want)
	}
}

// TestStore_Acquire_ResumesExisting verifies the resume path:
// Acquire after Release restores the session, clears ExpiresAt, and
// preserves Attachment.
func TestStore_Acquire_ResumesExisting(t *testing.T) {
	// Arrange
	clock := newFakeClock(time.Unix(1_700_000_000, 0))
	s := session.NewStore(session.WithClock(clock.Now))
	first, err := s.Acquire("c", 30*time.Second)
	if err != nil {
		t.Fatalf("first Acquire: %v", err)
	}
	type payload struct{ foo string }
	original := &payload{foo: "bar"}
	if err := s.SetAttachment("c", original); err != nil {
		t.Fatalf("SetAttachment: %v", err)
	}
	if err := s.Release("c"); err != nil {
		t.Fatalf("Release: %v", err)
	}
	// Advance within expiry window.
	clock.Advance(10 * time.Second)

	// Act
	second, err := s.Acquire("c", 60*time.Second)

	// Assert
	if err != nil {
		t.Fatalf("second Acquire: %v", err)
	}
	if second.ClientID != first.ClientID {
		t.Errorf("resumed ClientID: got %q, want %q", second.ClientID, first.ClientID)
	}
	if second.ExpiryInterval != 60*time.Second {
		t.Errorf("ExpiryInterval after resume: got %v, want 60s (new interval wins)", second.ExpiryInterval)
	}
	if !second.ExpiresAt.IsZero() {
		t.Errorf("ExpiresAt after resume: got %v, want zero", second.ExpiresAt)
	}
	got, err := s.Get("c")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Attachment != original {
		t.Errorf("Attachment: got %v, want preserved original %v", got.Attachment, original)
	}
}

// TestStore_Sweep_EvictsExpiredDetached is the Sweep acceptance:
// a session Released and left past its expiry window is removed on
// Sweep.
func TestStore_Sweep_EvictsExpiredDetached(t *testing.T) {
	// Arrange
	clock := newFakeClock(time.Unix(1_700_000_000, 0))
	s := session.NewStore(session.WithClock(clock.Now))
	if _, err := s.Acquire("c", 5*time.Second); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if err := s.Release("c"); err != nil {
		t.Fatalf("Release: %v", err)
	}

	// Act — advance past the expiry window, then Sweep.
	clock.Advance(6 * time.Second)
	evicted := s.Sweep()

	// Assert
	if evicted != 1 {
		t.Errorf("Sweep: got evicted=%d, want 1", evicted)
	}
	if got := s.Size(); got != 0 {
		t.Errorf("Size after sweep: got %d, want 0", got)
	}
	if _, err := s.Get("c"); !errors.Is(err, session.ErrUnknownSession) {
		t.Errorf("Get after sweep: got %v, want wrapping ErrUnknownSession", err)
	}
}

// TestStore_Sweep_KeepsAttached proves the safety side: attached
// sessions are never swept, regardless of ExpiresAt.
func TestStore_Sweep_KeepsAttached(t *testing.T) {
	// Arrange
	clock := newFakeClock(time.Unix(1_700_000_000, 0))
	s := session.NewStore(session.WithClock(clock.Now))
	if _, err := s.Acquire("still-here", 1*time.Second); err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	// Act — advance well past the expiry window, Sweep.
	clock.Advance(1 * time.Hour)
	evicted := s.Sweep()

	// Assert
	if evicted != 0 {
		t.Errorf("Sweep: got evicted=%d, want 0 (attached is safe)", evicted)
	}
	if got := s.Size(); got != 1 {
		t.Errorf("Size: got %d, want 1", got)
	}
}

// TestStore_Sweep_KeepsNotYetExpired covers the deadline edge: a
// detached session whose ExpiresAt is in the future stays.
func TestStore_Sweep_KeepsNotYetExpired(t *testing.T) {
	// Arrange
	clock := newFakeClock(time.Unix(1_700_000_000, 0))
	s := session.NewStore(session.WithClock(clock.Now))
	if _, err := s.Acquire("c", 30*time.Second); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if err := s.Release("c"); err != nil {
		t.Fatalf("Release: %v", err)
	}

	// Act — advance within the window, Sweep.
	clock.Advance(5 * time.Second)
	evicted := s.Sweep()

	// Assert
	if evicted != 0 {
		t.Errorf("Sweep: got evicted=%d, want 0 (still within expiry window)", evicted)
	}
	if got := s.Size(); got != 1 {
		t.Errorf("Size: got %d, want 1", got)
	}
}

// TestStore_Release_UnknownReturnsError covers the error contract
// for Release.
func TestStore_Release_UnknownReturnsError(t *testing.T) {
	// Arrange
	s := session.NewStore()

	// Act
	err := s.Release("nobody")

	// Assert
	if !errors.Is(err, session.ErrUnknownSession) {
		t.Errorf("got %v, want wrapping ErrUnknownSession", err)
	}
}

// TestStore_Acquire_InvalidInput covers the validation paths.
func TestStore_Acquire_InvalidInput(t *testing.T) {
	// Arrange
	s := session.NewStore()

	// Act + Assert — empty ID.
	if _, err := s.Acquire("", time.Second); !errors.Is(err, session.ErrInvalidClientID) {
		t.Errorf("empty ID: got %v, want wrapping ErrInvalidClientID", err)
	}
	// Negative expiry.
	if _, err := s.Acquire("c", -1*time.Second); !errors.Is(err, session.ErrInvalidExpiry) {
		t.Errorf("negative expiry: got %v, want wrapping ErrInvalidExpiry", err)
	}
	// Zero expiry is legal — session evicts on first Sweep after Release.
	if _, err := s.Acquire("c0", 0); err != nil {
		t.Errorf("zero expiry: got %v, want nil", err)
	}
}

// TestStore_Attachment_RoundTrip proves the opaque slot survives
// Set + Get.
func TestStore_Attachment_RoundTrip(t *testing.T) {
	// Arrange
	s := session.NewStore()
	if _, err := s.Acquire("c", time.Second); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	payload := map[string]int{"counter": 7}

	// Act
	if err := s.SetAttachment("c", payload); err != nil {
		t.Fatalf("SetAttachment: %v", err)
	}
	snap, err := s.Get("c")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	// Assert
	got, ok := snap.Attachment.(map[string]int)
	if !ok {
		t.Fatalf("Attachment type: got %T, want map[string]int", snap.Attachment)
	}
	if got["counter"] != 7 {
		t.Errorf("counter: got %d, want 7", got["counter"])
	}
}

// TestStore_Concurrent_AcquireReleaseIsSafe stresses the lock
// discipline under -race.
func TestStore_Concurrent_AcquireReleaseIsSafe(t *testing.T) {
	// Arrange
	s := session.NewStore()
	const n = 50
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := "c-" + string(rune('a'+(i%26))) + "-" + string(rune('a'+(i/26)))
			for j := 0; j < 20; j++ {
				if _, err := s.Acquire(id, time.Second); err != nil {
					t.Errorf("Acquire: %v", err)
					return
				}
				_ = s.Release(id)
			}
		}(i)
	}
	wg.Wait()
	// Final Sweep should not crash.
	s.Sweep()
}
