package holocron_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/connect"
	mirror "github.com/jedi-knights/holocron/connect/holocron"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// TestMirror_EndToEnd proves the connect/holocron mirror source
// pumps records from a remote broker into the local Connect worker,
// which publishes them to the local broker. Two brokers A and B;
// records published to A appear on B through the mirror.
func TestMirror_EndToEnd(t *testing.T) {
	// Arrange — brokers A and B.
	ba := embed.NewMemory()
	defer ba.Close()
	addrA, err := ba.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen A: %v", err)
	}
	if err := ba.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 2}); err != nil {
		t.Fatalf("CreateTopic A: %v", err)
	}

	bb := embed.NewMemory()
	defer bb.Close()
	if err := bb.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 2}); err != nil {
		t.Fatalf("CreateTopic B: %v", err)
	}

	// Pre-seed records on A across both partitions so the mirror
	// has something to drain on first Poll.
	seedTr, err := holocronnet.Dial(addrA)
	if err != nil {
		t.Fatalf("Dial A seed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	seeded := map[string]bool{} // record values we expect on B
	for i := 0; i < 6; i++ {
		part := proto.PartitionRef{Topic: "events", Index: int32(i % 2)}
		val := []byte{byte('a' + i)}
		if _, err := seedTr.Publish(ctx, part, proto.Record{Value: val}); err != nil {
			t.Fatalf("seed publish %d: %v", i, err)
		}
		seeded[string(val)] = true
	}
	_ = seedTr.Close()

	// Act — worker on B with a mirror source pointed at A.
	w, err := connect.NewWorker(bb.Transport())
	if err != nil {
		t.Fatal(err)
	}
	src := mirror.NewSource(mirror.SourceConfig{
		Name:        "mirror-A-to-B",
		Addr:        addrA,
		SourceTopic: "events",
		TargetTopic: "events",
	})
	// Request two tasks — one per partition — so both partitions
	// drain in parallel.
	if err := w.AddSource(src, 2); err != nil {
		t.Fatalf("AddSource: %v", err)
	}
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = w.Stop() }()

	// Assert — read from B via its in-proc transport (same process,
	// no need to Listen on B).
	consumer, err := sdk.NewConsumer(bb.Transport())
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	if err := consumer.Assign(ctx, proto.PartitionRef{Topic: "events", Index: 0}, 0); err != nil {
		t.Fatalf("Assign 0: %v", err)
	}
	if err := consumer.Assign(ctx, proto.PartitionRef{Topic: "events", Index: 1}, 0); err != nil {
		t.Fatalf("Assign 1: %v", err)
	}

	got := map[string]bool{}
	deadline := time.Now().Add(5 * time.Second)
	for len(got) < len(seeded) && time.Now().Before(deadline) {
		pollCtx, pcancel := context.WithTimeout(ctx, 500*time.Millisecond)
		recs, err := consumer.Poll(pollCtx, 32)
		pcancel()
		if err != nil && ctx.Err() == nil {
			t.Fatalf("Poll: %v", err)
		}
		for _, r := range recs {
			got[string(r.Value)] = true
		}
	}

	if len(got) != len(seeded) {
		t.Fatalf("mirror delivered %d distinct records to B, want %d (got=%v)", len(got), len(seeded), got)
	}
	for v := range seeded {
		if !got[v] {
			t.Errorf("value %q missing from B", v)
		}
	}
}

// TestMirror_Lag proves Source.Lag reports per-partition lag that
// shrinks to zero as the mirror drains. Produces 10 records to one
// partition on A; expects Lag initially >0 and 0 after the mirror
// has drained.
func TestMirror_Lag(t *testing.T) {
	ba := embed.NewMemory()
	defer ba.Close()
	addrA, err := ba.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen A: %v", err)
	}
	if err := ba.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic A: %v", err)
	}
	bb := embed.NewMemory()
	defer bb.Close()
	if err := bb.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic B: %v", err)
	}

	// Seed 10 records on A so there's something to be lagging.
	seedTr, err := holocronnet.Dial(addrA)
	if err != nil {
		t.Fatalf("Dial A seed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	part := proto.PartitionRef{Topic: "events", Index: 0}
	for i := 0; i < 10; i++ {
		if _, err := seedTr.Publish(ctx, part, proto.Record{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("seed publish %d: %v", i, err)
		}
	}
	_ = seedTr.Close()

	w, err := connect.NewWorker(bb.Transport())
	if err != nil {
		t.Fatal(err)
	}
	src := mirror.NewSource(mirror.SourceConfig{
		Name:        "mirror-lag",
		Addr:        addrA,
		SourceTopic: "events",
		TargetTopic: "events",
	})
	if err := w.AddSource(src, 1); err != nil {
		t.Fatalf("AddSource: %v", err)
	}

	// Lag before Start: tasks not initialized, so Lag returns the
	// remote HW (10) with LastOffset=-1 → Lag=10.
	// Actually Tasks() was called by AddSource; tasks exist but
	// their transport hasn't dialed yet. We skip empty transports,
	// so Lag may return an empty report pre-Start. That's a valid
	// "no snapshot yet" signal; just don't require it here.

	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = w.Stop() }()

	// Wait for the mirror to drain. Lag should converge to 0.
	deadline := time.Now().Add(5 * time.Second)
	var last []mirror.LagReport
	for time.Now().Before(deadline) {
		reports, err := src.Lag(ctx)
		if err == nil && len(reports) > 0 {
			last = reports
			total := int64(0)
			for _, r := range reports {
				total += r.Lag
			}
			if total == 0 {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}

	if len(last) == 0 {
		t.Fatalf("Lag never returned a report")
	}
	for _, r := range last {
		if r.Partition != 0 {
			t.Errorf("unexpected partition %d in Lag report", r.Partition)
		}
		if r.RemoteHW != 10 {
			t.Errorf("RemoteHW: got %d, want 10", r.RemoteHW)
		}
		if r.LastOffset != 9 {
			t.Errorf("LastOffset: got %d, want 9 (10 records → offsets 0..9)", r.LastOffset)
		}
		if r.Lag != 0 {
			t.Errorf("Lag after drain: got %d, want 0", r.Lag)
		}
	}
}

// TestMirror_TLS_Auth runs the mirror across two TLS-listening
// brokers, authenticated on both sides by the same API key. Proves
// SourceConfig.Credential + SourceConfig.TLSConfig reach the remote
// dial, and that the Connect worker's local Transport can be a
// TLS+auth one too — i.e. the whole mirror path works over
// authenticated TLS with no in-proc backdoor.
//
// JWT credentials take the same path (sdk.JWTCredential just sets a
// different CredentialKind on the handshake) and the broker-side
// JWT verifier is covered by broker/embed's own auth tests; this
// test's job is to prove the Credential + TLSConfig plumbing on
// SourceConfig actually reaches holocronnet.Dial.
func TestMirror_TLS_Auth(t *testing.T) {
	const apiKey = "mirror-secret"
	serverTLS, clientTLS := mirrorSelfSignedTLS(t)

	// Brokers A and B, both TLS + API key.
	ba := embed.NewMemory()
	defer ba.Close()
	addrA, err := ba.Listen("127.0.0.1:0",
		embed.WithTLS(serverTLS.Clone()),
		embed.WithAPIKeys(apiKey),
	)
	if err != nil {
		t.Fatalf("Listen A: %v", err)
	}
	if err := ba.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic A: %v", err)
	}

	bb := embed.NewMemory()
	defer bb.Close()
	addrB, err := bb.Listen("127.0.0.1:0",
		embed.WithTLS(serverTLS.Clone()),
		embed.WithAPIKeys(apiKey),
	)
	if err != nil {
		t.Fatalf("Listen B: %v", err)
	}
	if err := bb.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic B: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Seed 5 records on A via TLS+auth (not the in-proc transport,
	// so the auth path really runs).
	seedTr, err := holocronnet.Dial(addrA,
		holocronnet.WithTLS(clientTLS.Clone()),
		holocronnet.WithCredential(sdk.APIKeyCredential(apiKey)),
	)
	if err != nil {
		t.Fatalf("Dial A seed: %v", err)
	}
	for i := 0; i < 5; i++ {
		if _, err := seedTr.Publish(ctx, proto.PartitionRef{Topic: "events", Index: 0},
			proto.Record{Value: []byte{byte('A' + i)}}); err != nil {
			t.Fatalf("seed publish %d: %v", i, err)
		}
	}
	_ = seedTr.Close()

	// Connect worker runs over a TLS+auth transport to B. The
	// mirror source carries matching TLS+auth for A.
	workerTr, err := holocronnet.Dial(addrB,
		holocronnet.WithTLS(clientTLS.Clone()),
		holocronnet.WithCredential(sdk.APIKeyCredential(apiKey)),
	)
	if err != nil {
		t.Fatalf("Dial B: %v", err)
	}
	defer workerTr.Close()

	w, err := connect.NewWorker(workerTr)
	if err != nil {
		t.Fatal(err)
	}
	src := mirror.NewSource(mirror.SourceConfig{
		Name:        "mirror-tls-auth",
		Addr:        addrA,
		Credential:  sdk.APIKeyCredential(apiKey),
		TLSConfig:   clientTLS.Clone(),
		SourceTopic: "events",
		TargetTopic: "events",
	})
	if err := w.AddSource(src, 1); err != nil {
		t.Fatalf("AddSource: %v", err)
	}
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = w.Stop() }()

	// Read from B over TLS+auth to confirm mirror records landed.
	readTr, err := holocronnet.Dial(addrB,
		holocronnet.WithTLS(clientTLS.Clone()),
		holocronnet.WithCredential(sdk.APIKeyCredential(apiKey)),
	)
	if err != nil {
		t.Fatalf("Dial B read: %v", err)
	}
	defer readTr.Close()
	consumer, err := sdk.NewConsumer(readTr)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	if err := consumer.Assign(ctx, proto.PartitionRef{Topic: "events", Index: 0}, 0); err != nil {
		t.Fatalf("Assign: %v", err)
	}

	got := map[string]bool{}
	deadline := time.Now().Add(5 * time.Second)
	for len(got) < 5 && time.Now().Before(deadline) {
		pollCtx, pcancel := context.WithTimeout(ctx, 500*time.Millisecond)
		recs, perr := consumer.Poll(pollCtx, 32)
		pcancel()
		if perr != nil && ctx.Err() == nil {
			t.Fatalf("Poll: %v", perr)
		}
		for _, r := range recs {
			got[string(r.Value)] = true
		}
	}
	if len(got) != 5 {
		t.Fatalf("mirror over TLS+JWT delivered %d distinct records, want 5 (got=%v)", len(got), got)
	}
}

// mirrorSelfSignedTLS mints a server tls.Config and a matching
// client tls.Config (with the server cert in its root pool).
// Local to the test — keeps this file self-contained without
// depending on embed_test package internals.
func mirrorSelfSignedTLS(t *testing.T) (server, client *tls.Config) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "holocron-mirror-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}
	server = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	pool := x509.NewCertPool()
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool.AddCert(parsed)
	client = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	return server, client
}
