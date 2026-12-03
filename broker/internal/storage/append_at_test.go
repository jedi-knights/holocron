package storage_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jedi-knights/holocron/broker/internal/storage"
	"github.com/jedi-knights/holocron/proto"
)

// AppendAt is the offset-aligned write that stage-9 record catch-up
// needs: a follower replaying Raft log entries must persist records
// at the leader-assigned offsets, not re-sequence from zero. The
// contract is "append iff expectedOffset == next-to-append"; any
// mismatch is a programming error (the caller lost track of the
// log state) and returns ErrOffsetMismatch without mutating state.
//
// Covered by table-driven tests against both Store implementations
// so the contract stays identical on MemoryStore and FileStore.

func TestStore_AppendAt_AcceptsCorrectOffset(t *testing.T) {
	stores := []struct {
		name string
		s    storage.Store
	}{
		{"memory", storage.NewMemoryStore()},
		{"file", mustFileStore(t)},
	}
	for _, tc := range stores {
		t.Run(tc.name, func(t *testing.T) {
			// Arrange
			defer tc.s.Close()
			ctx := context.Background()
			p := proto.PartitionRef{Topic: "t", Index: 0}

			// Act — fresh partition, expectedOffset 0.
			off, err := tc.s.AppendAt(ctx, p, 0, proto.Record{Value: []byte("a")})

			// Assert
			if err != nil {
				t.Fatalf("AppendAt(0): %v", err)
			}
			if off != 0 {
				t.Errorf("returned offset: got %d, want 0", off)
			}
			hw, err := tc.s.HighWater(ctx, p)
			if err != nil {
				t.Fatalf("HighWater: %v", err)
			}
			if hw != 1 {
				t.Errorf("HighWater after one append: got %d, want 1", hw)
			}
		})
	}
}

func TestStore_AppendAt_RejectsWrongOffset(t *testing.T) {
	stores := []struct {
		name string
		s    storage.Store
	}{
		{"memory", storage.NewMemoryStore()},
		{"file", mustFileStore(t)},
	}
	for _, tc := range stores {
		t.Run(tc.name, func(t *testing.T) {
			// Arrange
			defer tc.s.Close()
			ctx := context.Background()
			p := proto.PartitionRef{Topic: "t", Index: 0}
			if _, err := tc.s.AppendAt(ctx, p, 0, proto.Record{Value: []byte("a")}); err != nil {
				t.Fatalf("seed AppendAt(0): %v", err)
			}

			// Act — try to append at offset 7 when next-to-append is 1.
			_, err := tc.s.AppendAt(ctx, p, 7, proto.Record{Value: []byte("gap")})

			// Assert
			if err == nil {
				t.Fatal("AppendAt(7) should have failed on a 1-record partition")
			}
			if !errors.Is(err, storage.ErrOffsetMismatch) {
				t.Errorf("got %v, want ErrOffsetMismatch", err)
			}
			// State is untouched — HighWater still reports 1, not 2.
			hw, err := tc.s.HighWater(ctx, p)
			if err != nil {
				t.Fatalf("HighWater: %v", err)
			}
			if hw != 1 {
				t.Errorf("HighWater after rejected AppendAt: got %d, want 1 (no mutation)", hw)
			}
		})
	}
}

func TestStore_AppendAt_SequentialCatchUp(t *testing.T) {
	// Arrange: simulate a follower catching up an empty store to
	// offset 4 by replaying in order. This is the stage-9 use case.
	stores := []struct {
		name string
		s    storage.Store
	}{
		{"memory", storage.NewMemoryStore()},
		{"file", mustFileStore(t)},
	}
	for _, tc := range stores {
		t.Run(tc.name, func(t *testing.T) {
			defer tc.s.Close()
			ctx := context.Background()
			p := proto.PartitionRef{Topic: "t", Index: 0}

			// Act
			for i := int64(0); i < 5; i++ {
				off, err := tc.s.AppendAt(ctx, p, i, proto.Record{Value: []byte{byte('a' + i)}})
				if err != nil {
					t.Fatalf("AppendAt(%d): %v", i, err)
				}
				if off != i {
					t.Errorf("AppendAt(%d) returned offset %d, want %d", i, off, i)
				}
			}

			// Assert — records readable at their assigned offsets.
			recs, err := tc.s.Read(ctx, p, 0, 5)
			if err != nil {
				t.Fatalf("Read: %v", err)
			}
			if len(recs) != 5 {
				t.Fatalf("Read returned %d records, want 5", len(recs))
			}
			for i, r := range recs {
				if r.Offset != int64(i) {
					t.Errorf("record %d: offset %d, want %d", i, r.Offset, i)
				}
			}
		})
	}
}

func mustFileStore(t *testing.T) storage.Store {
	t.Helper()
	s, err := storage.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	return s
}
