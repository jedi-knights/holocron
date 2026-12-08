package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// runWatch streams lifecycle events from a broker's /events SSE
// endpoint and pretty-prints each one. Enabled on the daemon via
// --metrics-listen; the events share the metrics HTTP server.
//
// This is operator sugar, not a wire-protocol RPC — the stream is
// plain HTTP server-sent events so curl / any SSE client works too.
// Example: `curl -N http://broker:9093/events`.
func runWatch(args []string) error {
	fs := flag.NewFlagSet("watch", flag.ContinueOnError)
	url := fs.String("url", "http://127.0.0.1:9093/events", "broker /events SSE URL")
	jsonOut := fs.Bool("json", false, "emit each event as a JSON line instead of the human format")
	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, *url, nil)
	if err != nil {
		return fmt.Errorf("watch: build request: %w", err)
	}
	req.Header.Set("Accept", "text/event-stream")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("watch: GET %s: %w", *url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("watch: GET %s: status %d: %s", *url, resp.StatusCode, body)
	}

	fmt.Fprintf(os.Stderr, "watching %s — Ctrl-C to stop\n", *url)
	return streamSSE(resp.Body, os.Stdout, *jsonOut)
}

// watchEvent mirrors broker/internal/events.Event. Duplicated so
// the CLI doesn't import broker-internal packages.
type watchEvent struct {
	Kind         string    `json:"kind"`
	Topic        string    `json:"topic"`
	Timestamp    time.Time `json:"at"`
	Partitions   int32     `json:"partitions,omitempty"`
	RetentionMs  int64     `json:"retention_ms,omitempty"`
	SegmentBytes int64     `json:"segment_bytes,omitempty"`
	Account      string    `json:"account,omitempty"`
	// Activity-window fields.
	WindowMs        int64 `json:"window_ms,omitempty"`
	RecordsProduced int64 `json:"records_produced,omitempty"`
	RecordsConsumed int64 `json:"records_consumed,omitempty"`
	BytesProduced   int64 `json:"bytes_produced,omitempty"`
	BytesConsumed   int64 `json:"bytes_consumed,omitempty"`
}

// streamSSE scans an SSE body, decodes each `data:` line as an
// event, and writes the formatted result to out. Exits when the
// body closes (server disconnect) or context cancels (Ctrl-C).
func streamSSE(body io.Reader, out io.Writer, asJSON bool) error {
	scanner := bufio.NewScanner(body)
	// SSE frames are small; a 1 MiB cap is generous and bounded.
	scanner.Buffer(make([]byte, 0, 4096), 1<<20)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimPrefix(line, "data: ")
		if asJSON {
			fmt.Fprintln(out, payload)
			continue
		}
		var ev watchEvent
		if err := json.Unmarshal([]byte(payload), &ev); err != nil {
			// Unknown shape — print raw so the operator still sees it.
			fmt.Fprintln(out, payload)
			continue
		}
		fmt.Fprintln(out, formatEvent(ev))
	}
	return scanner.Err()
}

// formatEvent renders an event as a single aligned line. Kept
// minimal so tail'ing the stream in a terminal stays readable.
func formatEvent(ev watchEvent) string {
	var detail string
	switch ev.Kind {
	case "topic.created":
		detail = fmt.Sprintf("partitions=%d", ev.Partitions)
		if ev.RetentionMs > 0 {
			detail += fmt.Sprintf(" retention=%dms", ev.RetentionMs)
		}
		if ev.SegmentBytes > 0 {
			detail += fmt.Sprintf(" segment=%dB", ev.SegmentBytes)
		}
		if ev.Account != "" {
			detail += fmt.Sprintf(" account=%s", ev.Account)
		}
	case "topic.updated":
		parts := []string{}
		if ev.RetentionMs > 0 {
			parts = append(parts, fmt.Sprintf("retention=%dms", ev.RetentionMs))
		}
		if ev.SegmentBytes > 0 {
			parts = append(parts, fmt.Sprintf("segment=%dB", ev.SegmentBytes))
		}
		detail = strings.Join(parts, " ")
	case "topic.activity":
		parts := []string{}
		if ev.RecordsProduced > 0 {
			parts = append(parts, fmt.Sprintf("produced=%d(%dB)", ev.RecordsProduced, ev.BytesProduced))
		}
		if ev.RecordsConsumed > 0 {
			parts = append(parts, fmt.Sprintf("consumed=%d(%dB)", ev.RecordsConsumed, ev.BytesConsumed))
		}
		if ev.WindowMs > 0 {
			parts = append(parts, fmt.Sprintf("window=%dms", ev.WindowMs))
		}
		detail = strings.Join(parts, " ")
	}
	ts := ev.Timestamp.Local().Format("15:04:05")
	if detail == "" {
		return fmt.Sprintf("%s  %-14s  %s", ts, ev.Kind, ev.Topic)
	}
	return fmt.Sprintf("%s  %-14s  %-24s  %s", ts, ev.Kind, ev.Topic, detail)
}
