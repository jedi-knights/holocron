package main

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

// TestStreamSSE_PrettyFormat covers the human-facing output —
// filters the SSE "data:" lines, decodes each event, formats on
// one line with the kind, topic, and relevant detail fields.
func TestStreamSSE_PrettyFormat(t *testing.T) {
	// Arrange — three events interleaved with SSE event-type and
	// comment lines the parser must ignore.
	raw := strings.Join([]string{
		": holocron events stream opened",
		"event: topic.created",
		`data: {"kind":"topic.created","topic":"orders","at":"2026-01-02T03:04:05Z","partitions":4,"retention_ms":3600000}`,
		"",
		"event: topic.deleted",
		`data: {"kind":"topic.deleted","topic":"orders","at":"2026-01-02T03:05:00Z"}`,
		"",
		": ping",
		"event: topic.updated",
		`data: {"kind":"topic.updated","topic":"events","at":"2026-01-02T03:06:00Z","segment_bytes":1048576}`,
		"",
	}, "\n")

	// Act
	var out bytes.Buffer
	if err := streamSSE(strings.NewReader(raw), &out, false); err != nil {
		t.Fatal(err)
	}

	// Assert — three formatted lines, kinds + detail fields present.
	s := out.String()
	for _, want := range []string{
		"topic.created",
		"topic.deleted",
		"topic.updated",
		"orders",
		"events",
		"partitions=4",
		"retention=3600000ms",
		"segment=1048576B",
	} {
		if !strings.Contains(s, want) {
			t.Errorf("missing %q in output:\n%s", want, s)
		}
	}
	// Comment and event: lines must not surface as output rows.
	if strings.Contains(s, "holocron events stream opened") {
		t.Errorf("comment line leaked into output:\n%s", s)
	}
}

// TestStreamSSE_JSONPassthrough covers --json mode: each data line
// is printed verbatim, one per event.
func TestStreamSSE_JSONPassthrough(t *testing.T) {
	// Arrange
	raw := strings.Join([]string{
		`data: {"kind":"topic.created","topic":"a"}`,
		"",
		`data: {"kind":"topic.deleted","topic":"a"}`,
		"",
	}, "\n")

	// Act
	var out bytes.Buffer
	if err := streamSSE(strings.NewReader(raw), &out, true); err != nil {
		t.Fatal(err)
	}

	// Assert — two lines, exactly the payloads.
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d lines, want 2:\n%s", len(lines), out.String())
	}
	if !strings.Contains(lines[0], `"kind":"topic.created"`) || !strings.Contains(lines[1], `"kind":"topic.deleted"`) {
		t.Errorf("unexpected payloads:\n%s", out.String())
	}
}

// TestFormatEvent_TopicCreatedWithDetails covers the one-liner
// renderer for a topic.created event with all optional fields set.
func TestFormatEvent_TopicCreatedWithDetails(t *testing.T) {
	// Arrange
	ev := watchEvent{
		Kind:         "topic.created",
		Topic:        "orders",
		Timestamp:    time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		Partitions:   4,
		RetentionMs:  1000,
		SegmentBytes: 2048,
		Account:      "alice",
	}

	// Act
	line := formatEvent(ev)

	// Assert — every field present.
	for _, want := range []string{"topic.created", "orders", "partitions=4", "retention=1000ms", "segment=2048B", "account=alice"} {
		if !strings.Contains(line, want) {
			t.Errorf("missing %q in %q", want, line)
		}
	}
}

// TestFormatEvent_TopicActivityWithCounters covers the renderer for
// a topic.activity event — produced/consumed totals plus window.
func TestFormatEvent_TopicActivityWithCounters(t *testing.T) {
	// Arrange
	ev := watchEvent{
		Kind:            "topic.activity",
		Topic:           "orders",
		Timestamp:       time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		WindowMs:        1000,
		RecordsProduced: 120,
		BytesProduced:   4096,
		RecordsConsumed: 95,
		BytesConsumed:   3200,
	}

	// Act
	line := formatEvent(ev)

	// Assert
	for _, want := range []string{"topic.activity", "orders", "produced=120(4096B)", "consumed=95(3200B)", "window=1000ms"} {
		if !strings.Contains(line, want) {
			t.Errorf("missing %q in %q", want, line)
		}
	}
}
