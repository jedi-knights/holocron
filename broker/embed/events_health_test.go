package embed_test

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
)

// scrapeMetric returns the value of a single unlabelled series from the
// broker's Prometheus exposition, and whether it was present at all.
func scrapeMetric(t *testing.T, metricsAddr, name string) (string, bool) {
	t.Helper()
	body, code := getRaw(t, "http://"+metricsAddr+"/metrics", "")
	if code != http.StatusOK {
		t.Fatalf("GET /metrics: status %d", code)
	}
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, name+" ") {
			return strings.TrimSpace(strings.TrimPrefix(line, name+" ")), true
		}
	}
	return "", false
}

func TestEmbed_MetricsExposeEventBusHealthOnAQuietBroker(t *testing.T) {
	// The zero case is the one that matters: an alert on dropped
	// events must be armed before the first drop, which needs the
	// series to already exist.
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}

	// Act / Assert
	for _, tc := range []struct{ name, want string }{
		{name: "holocron_events_subscribers", want: "0"},
		{name: "holocron_events_dropped_total", want: "0"},
	} {
		got, ok := scrapeMetric(t, metricsAddr, tc.name)
		if !ok {
			t.Errorf("%s absent from the exposition", tc.name)
			continue
		}
		if got != tc.want {
			t.Errorf("%s = %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestEmbed_EventsSubscribersGaugeTracksOpenStreams(t *testing.T) {
	// Arrange
	b := embed.NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	metricsAddr, err := b.ListenMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenMetrics: %v", err)
	}
	if got, _ := scrapeMetric(t, metricsAddr, "holocron_events_subscribers"); got != "0" {
		t.Fatalf("subscribers = %s before subscribing, want 0", got)
	}

	// Act — one SSE stream, held open by asking for an event that has
	// not happened yet.
	res := startStream(t, "http://"+metricsAddr+"/events", "", 1)

	// Assert — the gauge reflects the live subscriber. It is a gauge
	// precisely because this moves both ways.
	waitForMetric(t, metricsAddr, "holocron_events_subscribers", "1")

	// And it falls back when the stream ends.
	if err := b.CreateTopic(embed.TopicSpec{Name: "done", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	_ = await(t, res)
	waitForMetric(t, metricsAddr, "holocron_events_subscribers", "0")
}

// waitForMetric polls until a series reaches want. Subscribe and
// unsubscribe happen on the handler's goroutine, so a scrape issued
// immediately after a stream opens or closes races that bookkeeping.
func waitForMetric(t *testing.T, metricsAddr, name, want string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var got string
	for time.Now().Before(deadline) {
		got, _ = scrapeMetric(t, metricsAddr, name)
		if got == want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s = %q after 5s, want %q", name, got, want)
}
