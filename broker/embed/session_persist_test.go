package embed_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/jedi-knights/holocron/broker/embed"
)

// TestBroker_SessionTable_SurvivesRestart is the slice-5 acceptance:
// sessions acquired on a disk-backed broker are present on a fresh
// broker opened against the same directory. Only metadata survives
// (ADR-0005 expiry behavior); the Attachment slot is intentionally
// not persisted.
func TestBroker_SessionTable_SurvivesRestart(t *testing.T) {
	// Arrange
	dir := t.TempDir()
	b, err := embed.NewDisk(dir)
	if err != nil {
		t.Fatalf("NewDisk 1: %v", err)
	}
	store := b.Sessions()
	if store == nil {
		t.Fatal("Sessions() returned nil")
	}
	// Register two sessions, one attached and one released.
	if _, err := store.Acquire("c1", 5*60_000_000_000); err != nil {
		t.Fatalf("Acquire c1: %v", err)
	}
	if _, err := store.Acquire("c2", 5*60_000_000_000); err != nil {
		t.Fatalf("Acquire c2: %v", err)
	}
	if err := store.Release("c2"); err != nil {
		t.Fatalf("Release c2: %v", err)
	}

	// Act — close + reopen.
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// The sessions file should exist on disk.
	if _, err := os.Stat(filepath.Join(dir, "sessions.json")); err != nil {
		t.Fatalf("sessions.json after Close: %v", err)
	}
	b2, err := embed.NewDisk(dir)
	if err != nil {
		t.Fatalf("NewDisk 2: %v", err)
	}
	defer b2.Close()

	// Assert — both sessions restored, both now detached.
	store2 := b2.Sessions()
	if got := store2.Size(); got != 2 {
		t.Errorf("Size after reopen: got %d, want 2", got)
	}
	if store2.IsAttached("c1") {
		t.Error("c1 should be detached after restart")
	}
	if store2.IsAttached("c2") {
		t.Error("c2 should be detached after restart")
	}
	if _, err := store2.Get("c1"); err != nil {
		t.Errorf("Get c1: %v", err)
	}
	if _, err := store2.Get("c2"); err != nil {
		t.Errorf("Get c2: %v", err)
	}
}
