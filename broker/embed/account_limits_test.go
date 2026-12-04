package embed_test

import (
	"context"
	"testing"
	"time"

	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/proto"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
	"github.com/jedi-knights/holocron/sdk"
)

// Fourth slice of multi-tenancy isolation (Wave 1): cap how much
// capacity one account can own. Enforcement fires at CreateTopic:
// before committing to the registry, the server counts the caller
// account's existing topics and sums their partitions and rejects
// when the proposed create would exceed either limit.
//
// Error shape mirrors the other multi-tenancy slices — StatusForbidden
// with a message naming which limit tripped. StatusInvalidRequest is
// reserved for malformed requests.

func TestEmbed_AccountLimits_MaxTopicsBlocksFurtherCreate(t *testing.T) {
	// Arrange: alice can own at most 2 topics.
	pub, priv := mustEd25519Keypair(t)
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0",
		embed.WithAuthVerifier(auth.NewEd25519Verifier(pub)),
		embed.WithAccountLimits(map[string]embed.AccountLimits{
			"alice": {MaxTopics: 2},
		}),
	)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	alice := mustDialWithJWT(t, addr, issueTenantToken(t, priv, "alice", "alice"))
	defer alice.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Act: first two land, third trips the cap.
	if err := alice.CreateTopic(ctx, sdk.TopicSpec{Name: "alice.one", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic(one): %v", err)
	}
	if err := alice.CreateTopic(ctx, sdk.TopicSpec{Name: "alice.two", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic(two): %v", err)
	}
	err = alice.CreateTopic(ctx, sdk.TopicSpec{Name: "alice.three", PartitionCount: 1})

	// Assert
	if err == nil {
		t.Fatal("CreateTopic(three) should have been forbidden")
	}
	if !proto.IsStatus(err, proto.StatusForbidden) {
		t.Errorf("got %v, want StatusForbidden", err)
	}
}

func TestEmbed_AccountLimits_MaxPartitionsBlocksOversizedCreate(t *testing.T) {
	// Arrange: alice can own at most 4 partitions total.
	pub, priv := mustEd25519Keypair(t)
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0",
		embed.WithAuthVerifier(auth.NewEd25519Verifier(pub)),
		embed.WithAccountLimits(map[string]embed.AccountLimits{
			"alice": {MaxPartitions: 4},
		}),
	)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	alice := mustDialWithJWT(t, addr, issueTenantToken(t, priv, "alice", "alice"))
	defer alice.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Act: 3 + 1 fits (4 total), the next 2 would push to 6.
	if err := alice.CreateTopic(ctx, sdk.TopicSpec{Name: "alice.a", PartitionCount: 3}); err != nil {
		t.Fatalf("CreateTopic(a,3): %v", err)
	}
	if err := alice.CreateTopic(ctx, sdk.TopicSpec{Name: "alice.b", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic(b,1): %v", err)
	}
	err = alice.CreateTopic(ctx, sdk.TopicSpec{Name: "alice.c", PartitionCount: 2})

	// Assert
	if err == nil {
		t.Fatal("CreateTopic(c,2) should have been forbidden (would push alice to 6 > 4)")
	}
	if !proto.IsStatus(err, proto.StatusForbidden) {
		t.Errorf("got %v, want StatusForbidden", err)
	}
}

func TestEmbed_AccountLimits_IsolatesTenants(t *testing.T) {
	// Arrange: alice has a tight limit; bob is unlimited.
	pub, priv := mustEd25519Keypair(t)
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0",
		embed.WithAuthVerifier(auth.NewEd25519Verifier(pub)),
		embed.WithAccountLimits(map[string]embed.AccountLimits{
			"alice": {MaxTopics: 1},
		}),
	)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	alice := mustDialWithJWT(t, addr, issueTenantToken(t, priv, "alice", "alice"))
	defer alice.Close()
	bob := mustDialWithJWT(t, addr, issueTenantToken(t, priv, "bob", "bob"))
	defer bob.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Act / Assert: alice's limit must not apply to bob.
	for i := 0; i < 3; i++ {
		name := "bob." + string(rune('a'+i))
		if err := bob.CreateTopic(ctx, sdk.TopicSpec{Name: name, PartitionCount: 1}); err != nil {
			t.Fatalf("bob CreateTopic(%s): %v (alice's limit must not apply)", name, err)
		}
	}
}

func TestEmbed_AccountLimits_EmptyAccountBypasses(t *testing.T) {
	// Arrange: no verifier → every Principal is Anonymous with
	// Account == "". Even with an "alice"-keyed limit configured,
	// the empty account matches no entry and is unlimited.
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0",
		embed.WithAccountLimits(map[string]embed.AccountLimits{
			"alice": {MaxTopics: 1},
		}),
	)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	tr, err := holocronnet.Dial(addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer tr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Act / Assert: an anonymous caller can create past "alice"'s cap.
	for i := 0; i < 3; i++ {
		name := "events-" + string(rune('a'+i))
		if err := tr.CreateTopic(ctx, sdk.TopicSpec{Name: name, PartitionCount: 1}); err != nil {
			t.Errorf("anonymous CreateTopic(%s): %v — limit must not apply without account", name, err)
		}
	}
}
