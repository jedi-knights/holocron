package embed_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
)

// Third slice of multi-tenancy isolation (Wave 1): rate-limit by
// holocron.account rather than by per-connection API-key subject, so
// the quota unit matches the tenancy unit. Alice's five service
// tokens share one budget; a noisy tenant can't starve a neighbour.
// The existing per-subject WithQuotas is untouched — the two axes
// coexist, either or both can apply.

func TestEmbed_AccountQuota_ProduceRateLimited(t *testing.T) {
	// Arrange: 100 B/s produce quota for account "alice".
	pub, priv := mustEd25519Keypair(t)
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0",
		embed.WithAuthVerifier(auth.NewEd25519Verifier(pub)),
		embed.WithAccountQuotas(map[string]embed.Quota{
			"alice": {ProduceBytesPerSec: 100},
		}),
	)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	alice := mustDialWithJWT(t, addr, issueTenantToken(t, priv, "alice", "alice"))
	defer alice.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := alice.CreateTopic(ctx, sdk.TopicSpec{Name: "alice.events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	producer, err := sdk.NewProducer(alice)
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer producer.Close()

	// Act — first 50B fits the 100B burst; second 80B overflows the
	// remaining 50B → expect rate-limited.
	if _, err := producer.Send(ctx, "alice.events", proto.Record{Value: make([]byte, 50)}); err != nil {
		t.Fatalf("first produce: %v", err)
	}
	_, err = producer.Send(ctx, "alice.events", proto.Record{Value: make([]byte, 80)})

	// Assert
	if err == nil {
		t.Fatal("expected rate-limited error, got nil")
	}
	var pe *proto.ProtocolError
	if !errors.As(err, &pe) || pe.Status != proto.StatusRateLimited {
		t.Fatalf("got %v, want StatusRateLimited", err)
	}
}

func TestEmbed_AccountQuota_IsolatesTenants(t *testing.T) {
	// Arrange: 100 B/s quota on alice only; bob is unlimited.
	pub, priv := mustEd25519Keypair(t)
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0",
		embed.WithAuthVerifier(auth.NewEd25519Verifier(pub)),
		embed.WithAccountQuotas(map[string]embed.Quota{
			"alice": {ProduceBytesPerSec: 100},
		}),
	)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	alice := mustDialWithJWT(t, addr, issueTenantToken(t, priv, "alice", "alice"))
	defer alice.Close()
	bob := mustDialWithJWT(t, addr, issueTenantToken(t, priv, "bob", "bob"))
	defer bob.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := alice.CreateTopic(ctx, sdk.TopicSpec{Name: "alice.events", PartitionCount: 1}); err != nil {
		t.Fatalf("alice CreateTopic: %v", err)
	}
	if err := bob.CreateTopic(ctx, sdk.TopicSpec{Name: "bob.events", PartitionCount: 1}); err != nil {
		t.Fatalf("bob CreateTopic: %v", err)
	}
	bobProducer, err := sdk.NewProducer(bob)
	if err != nil {
		t.Fatalf("bob NewProducer: %v", err)
	}
	defer bobProducer.Close()

	// Act / Assert: bob produces way past alice's 100 B/s budget
	// without being throttled. A per-subject quota keyed on token
	// subjects would also let bob through here, but the test
	// establishes the isolation contract explicitly.
	for i := 0; i < 5; i++ {
		if _, err := bobProducer.Send(ctx, "bob.events", proto.Record{Value: make([]byte, 200)}); err != nil {
			t.Fatalf("bob produce #%d: %v (alice's quota must not apply)", i, err)
		}
	}
}

func TestEmbed_AccountQuota_FetchRateLimited(t *testing.T) {
	// Arrange: unlimited producer seeds the topic; tenant alice's
	// account-quota fetch bucket is tiny.
	pub, priv := mustEd25519Keypair(t)
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0",
		embed.WithAuthVerifier(auth.NewEd25519Verifier(pub)),
		embed.WithAccountQuotas(map[string]embed.Quota{
			"alice": {FetchBytesPerSec: 10},
		}),
	)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	alice := mustDialWithJWT(t, addr, issueTenantToken(t, priv, "alice", "alice"))
	defer alice.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := alice.CreateTopic(ctx, sdk.TopicSpec{Name: "alice.events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	// Seed the topic by dialing anonymously to bypass the fetch
	// quota — the quota only applies to alice-authenticated fetches.
	// A 128B record is enough to exceed the 10B-per-second fetch
	// bucket on the very first poll.
	seedTr, err := holocronnet.Dial(addr, holocronnet.WithCredential(sdk.JWTCredential(
		issueTenantToken(t, priv, "alice-seeder", "alice"),
	)))
	if err != nil {
		t.Fatalf("Dial seeder: %v", err)
	}
	defer seedTr.Close()
	seedProd, err := sdk.NewProducer(seedTr)
	if err != nil {
		t.Fatalf("seeder NewProducer: %v", err)
	}
	defer seedProd.Close()
	if _, err := seedProd.Send(ctx, "alice.events", proto.Record{Value: make([]byte, 128)}); err != nil {
		t.Fatalf("seed produce: %v", err)
	}

	consumer, err := sdk.NewConsumer(alice)
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	defer consumer.Close()
	if err := consumer.Assign(ctx, proto.PartitionRef{Topic: "alice.events", Index: 0}, 0); err != nil {
		t.Fatalf("Assign: %v", err)
	}

	// Act
	_, err = consumer.Poll(ctx, 1)

	// Assert
	var pe *proto.ProtocolError
	if !errors.As(err, &pe) || pe.Status != proto.StatusRateLimited {
		t.Fatalf("got %v, want StatusRateLimited", err)
	}
}
