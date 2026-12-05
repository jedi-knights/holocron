package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/proto"
)

// TestCLI_Mirror_DispatchErrors proves the mirror subcommand router
// surfaces user mistakes with actionable messages (missing subcommand,
// unknown subcommand, missing required flags) before trying any wire
// work. The mirror-logic path is covered end-to-end by
// connect/holocron/source_test.go — this test guards the CLI seam.
func TestCLI_Mirror_DispatchErrors(t *testing.T) {
	cases := []struct {
		name     string
		args     []string
		wantSubs string
	}{
		{
			name:     "no subcommand",
			args:     []string{"mirror"},
			wantSubs: "subcommand required",
		},
		{
			name:     "unknown subcommand",
			args:     []string{"mirror", "pause"},
			wantSubs: "unknown subcommand",
		},
		{
			name:     "start without --from",
			args:     []string{"mirror", "start", "--topic", "events"},
			wantSubs: "--from is required",
		},
		{
			name:     "start without --topic",
			args:     []string{"mirror", "start", "--from", "127.0.0.1:9092"},
			wantSubs: "--topic is required",
		},
		{
			name:     "start with negative --tasks",
			args:     []string{"mirror", "start", "--from", "127.0.0.1:9092", "--topic", "t", "--tasks", "-1"},
			wantSubs: "--tasks must be >= 0",
		},
		{
			name:     "push without --to",
			args:     []string{"mirror", "push", "--topic", "events"},
			wantSubs: "--to is required",
		},
		{
			name:     "push without --topic",
			args:     []string{"mirror", "push", "--to", "127.0.0.1:9092"},
			wantSubs: "--topic is required",
		},
		{
			name:     "push with zero --tasks",
			args:     []string{"mirror", "push", "--to", "127.0.0.1:9092", "--topic", "t", "--tasks", "0"},
			wantSubs: "--tasks must be > 0",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := run(tc.args)
			if err == nil {
				t.Fatalf("run(%v) succeeded; want error containing %q", tc.args, tc.wantSubs)
			}
			if !strings.Contains(err.Error(), tc.wantSubs) {
				t.Fatalf("run(%v) error = %q; want substring %q", tc.args, err.Error(), tc.wantSubs)
			}
		})
	}
}

// TestCLI_Mirror_Status_FindsPushMirrorGroups proves `mirror status`
// enumerates consumer groups matching the push-mirror naming
// convention and prints their per-partition lag. Sets up a group on
// the local broker the same way the sink would (JoinGroup + Commit),
// then runs `mirror status --json` and asserts the group appears in
// the output.
func TestCLI_Mirror_Status_FindsPushMirrorGroups(t *testing.T) {
	// Arrange — broker with a topic and a consumer group that
	// commits an offset. We don't need the actual mirror running;
	// `mirror status` only queries the broker's group machinery,
	// which the sink populates on its own.
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	if err := b.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Publish a record so the high-water moves off 0.
	if _, err := b.Transport().Publish(ctx, proto.PartitionRef{Topic: "events", Index: 0},
		proto.Record{Value: []byte("x")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	// Join a consumer group matching the mirror-push- prefix and
	// commit offset 0 — simulates a running sink that's one record
	// behind. The member stays joined; LeaveGroup can tear the
	// group down to the point where ListGroups doesn't surface it.
	if _, err := b.Transport().JoinGroup(ctx, "mirror-push-events", "", []string{"events"}); err != nil {
		t.Fatalf("JoinGroup: %v", err)
	}
	if err := b.Transport().Commit(ctx, "mirror-push-events",
		proto.PartitionRef{Topic: "events", Index: 0}, 0); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Act — run `mirror status --json` with stdout captured.
	var runErr error
	s := captureStdout(t, func() {
		runErr = run([]string{
			"mirror", "status",
			"--addr", addr,
			"--json",
		})
	})
	if runErr != nil {
		t.Fatalf("mirror status: %v (stdout=%s)", runErr, s)
	}

	// Assert — the JSON output names the group and reports lag=1
	// (high-water 1, committed 0).
	if !strings.Contains(s, `"group": "mirror-push-events"`) {
		t.Errorf("expected mirror-push-events in output; got %s", s)
	}
	if !strings.Contains(s, `"lag": 1`) {
		t.Errorf("expected lag:1 in output; got %s", s)
	}

	// Sanity: a non-matching prefix returns no entries.
	runErr = nil
	s2 := captureStdout(t, func() {
		runErr = run([]string{
			"mirror", "status",
			"--addr", addr,
			"--prefix", "nope-",
			"--json",
		})
	})
	if runErr != nil {
		t.Fatalf("mirror status with prefix: %v", runErr)
	}
	if got := strings.TrimSpace(s2); got != "null" && got != "[]" {
		t.Errorf("expected empty JSON for non-matching prefix; got %q", got)
	}
}
