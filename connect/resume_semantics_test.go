package connect_test

import (
	"testing"

	"github.com/jedi-knights/holocron/proto"
)

// Loosening an assertion to silence a flake risks loosening it until it
// catches nothing. TestWorker_OffsetStoreResumesAfterRestart fails
// roughly once in fifteen runs, so the relaxed check cannot be
// validated by running that test — these cases exercise the comparison
// directly instead, including the exact sequence the flake produced.
//
// The contract being encoded: a source connector commits its offset
// after producing, so a worker stopped between those steps leaves the
// next one resuming from before the last record it emitted. Delivery
// is at-least-once and in order. A repeat at the resume boundary is
// correct; a missing, reordered, or corrupted line is not.
func TestFirstOccurrenceOrder(t *testing.T) {
	lines := []string{"alpha", "bravo", "charlie", "delta", "echo"}

	tests := []struct {
		name      string
		delivered []string
		tolerated bool
		why       string
	}{
		{
			name:      "clean delivery",
			delivered: []string{"alpha", "bravo", "charlie", "delta", "echo"},
			tolerated: true,
			why:       "no restart duplication at all",
		},
		{
			name:      "adjacent duplicate at the resume boundary",
			delivered: []string{"alpha", "bravo", "charlie", "charlie", "delta", "echo"},
			tolerated: true,
			why:       "the shape the flake actually produced: w1 emitted charlie but committed bravo",
		},
		{
			name:      "non-adjacent replay from an earlier offset",
			delivered: []string{"alpha", "bravo", "charlie", "bravo", "charlie", "delta", "echo"},
			tolerated: true,
			why:       "w1 committed alpha then emitted through charlie; w2 replays from bravo",
		},
		{
			name:      "every record replayed",
			delivered: []string{"alpha", "bravo", "alpha", "bravo", "charlie", "delta", "echo"},
			tolerated: true,
			why:       "nothing was committed before the restart",
		},
		{
			name:      "a line never arrives",
			delivered: []string{"alpha", "bravo", "delta", "echo"},
			tolerated: false,
			why:       "data loss — the offset store skipped a record, which is the bug this test exists to catch",
		},
		{
			name:      "lines arrive out of order",
			delivered: []string{"alpha", "charlie", "bravo", "delta", "echo"},
			tolerated: false,
			why:       "per-partition ordering is the product's core guarantee",
		},
		{
			name:      "a value is corrupted",
			delivered: []string{"alpha", "bravo", "charlie", "delta", "ECHO"},
			tolerated: false,
			why:       "payload must survive the hop intact",
		},
		{
			name:      "nothing delivered",
			delivered: nil,
			tolerated: false,
			why:       "a silently dead pipeline must not pass",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Arrange
			records := make([]proto.Record, 0, len(tt.delivered))
			for _, v := range tt.delivered {
				records = append(records, proto.Record{Value: []byte(v)})
			}

			// Act
			got := firstOccurrenceOrder(records)
			accepted := equalStrings(got, lines)

			// Assert
			if accepted != tt.tolerated {
				verb := "rejected"
				if accepted {
					verb = "accepted"
				}
				t.Errorf("%s %v (reduced to %v); want tolerated=%v because %s",
					verb, tt.delivered, got, tt.tolerated, tt.why)
			}
		})
	}
}
