package main

import (
	"strings"
	"testing"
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
