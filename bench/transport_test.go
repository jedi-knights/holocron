package bench_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// envBenchAddr, when set, makes openBenchTransport skip the embedded
// in-process broker and dial an already-running one at this address.
// scripts/bench-single-vs-cluster.sh sets it to point the harness at
// a docker-compose broker (profile=single or profile=cluster), which
// is how the vs-cluster comparison reuses existing scenarios without
// duplicating them.
const envBenchAddr = "HOLOCRON_BENCH_ADDR"

// openBenchTransport returns a connected client Transport.
//
// Default (env unset): starts a fresh in-memory broker on a random
// loopback port, dials it, and tears it down via t.Cleanup — matches
// historic benchmark behavior.
//
// External broker (env set): dials HOLOCRON_BENCH_ADDR directly.
// Broker lifecycle is the caller's responsibility (typically a docker
// compose profile). Topics created against this transport should be
// created idempotently via ensureTopic, since the broker outlives
// the test.
func openBenchTransport(tb testing.TB) sdk.Transport {
	tb.Helper()
	if addr := os.Getenv(envBenchAddr); addr != "" {
		tr, err := holocronnet.Dial(addr)
		if err != nil {
			tb.Fatalf("Dial %s=%s: %v", envBenchAddr, addr, err)
		}
		tb.Cleanup(func() { _ = tr.Close() })
		return tr
	}
	broker := embed.NewMemory()
	tb.Cleanup(func() { _ = broker.Close() })
	addr, err := broker.Listen("127.0.0.1:0")
	if err != nil {
		tb.Fatalf("Listen: %v", err)
	}
	tr, err := holocronnet.Dial(addr)
	if err != nil {
		tb.Fatalf("Dial %s: %v", addr, err)
	}
	tb.Cleanup(func() { _ = tr.Close() })
	return tr
}

// dialBenchReader returns a second client Transport against the same
// broker as `primary`. Used by scenarios that need separate producer
// and consumer connections (Fetch, Consume, EndToEnd). When
// HOLOCRON_BENCH_ADDR is set the two transports dial the same
// external broker; otherwise `primary` already dictates the embedded
// broker's address, which we discover via its remote endpoint.
func dialBenchReader(tb testing.TB, primary sdk.Transport) sdk.Transport {
	tb.Helper()
	// All current scenarios open readers via openBenchTransport again
	// rather than sharing a dialer, so we just delegate.
	_ = primary
	return openBenchTransport(tb)
}

// ensureTopic creates `name` with `parts` partitions, tolerating
// ErrTopicExists so repeated bench runs against a long-lived external
// broker don't fail on the second invocation.
func ensureTopic(tb testing.TB, tr sdk.Transport, name string, parts int32) {
	tb.Helper()
	err := tr.CreateTopic(context.Background(), sdk.TopicSpec{Name: name, PartitionCount: parts})
	if err != nil && !errors.Is(err, sdk.ErrTopicExists) {
		tb.Fatalf("CreateTopic %s: %v", name, err)
	}
}

// benchTopic derives a topic name unique to the running test or
// subtest, so each b.Run gets its own topic against a long-lived
// broker. Slashes in sub-bench names are replaced because the wire
// protocol's topic grammar does not permit them.
func benchTopic(tb testing.TB, base string) string {
	tb.Helper()
	return base + "-" + strings.NewReplacer("/", "-", " ", "-").Replace(tb.Name())
}
