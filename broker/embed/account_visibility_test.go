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

// Acceptance tests for the first slice of multi-tenancy isolation
// (Wave 1): a topic created by a Principal carrying a holocron.account
// claim is only visible to Principals in the same account. The
// enforcement surface is ListTopics (filtered response) and Metadata
// (unknown-topic on mismatch — same reply shape as a topic that
// genuinely does not exist, so the broker never leaks existence to a
// wrong-tenant caller).

func TestEmbed_AccountVisibility_ListTopicsIsolatesTenants(t *testing.T) {
	// Arrange: one broker with a shared JWT verifier; two tenants
	// each create one topic through the authenticated wire path.
	pub, priv := mustEd25519Keypair(t)
	verifier := auth.NewEd25519Verifier(pub)

	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0", embed.WithAuthVerifier(verifier))
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}

	alice := mustDialWithJWT(t, addr, issueTenantToken(t, priv, "alice", "alice"))
	defer alice.Close()
	bob := mustDialWithJWT(t, addr, issueTenantToken(t, priv, "bob", "bob"))
	defer bob.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := alice.CreateTopic(ctx, sdk.TopicSpec{Name: "alice.alpha", PartitionCount: 1}); err != nil {
		t.Fatalf("alice CreateTopic alpha: %v", err)
	}
	if err := bob.CreateTopic(ctx, sdk.TopicSpec{Name: "bob.beta", PartitionCount: 1}); err != nil {
		t.Fatalf("bob CreateTopic beta: %v", err)
	}

	// Act
	aliceTopics, err := alice.ListTopics(ctx)
	if err != nil {
		t.Fatalf("alice ListTopics: %v", err)
	}
	bobTopics, err := bob.ListTopics(ctx)
	if err != nil {
		t.Fatalf("bob ListTopics: %v", err)
	}

	// Assert: each tenant sees only their own topic.
	if names := topicNames(aliceTopics); !equalSets(names, []string{"alice.alpha"}) {
		t.Errorf("alice ListTopics: got %v, want [alpha]", names)
	}
	if names := topicNames(bobTopics); !equalSets(names, []string{"bob.beta"}) {
		t.Errorf("bob ListTopics: got %v, want [beta]", names)
	}
}

func TestEmbed_AccountVisibility_MetadataDeniesCrossTenant(t *testing.T) {
	// Arrange
	pub, priv := mustEd25519Keypair(t)
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0", embed.WithAuthVerifier(auth.NewEd25519Verifier(pub)))
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	bob := mustDialWithJWT(t, addr, issueTenantToken(t, priv, "bob", "bob"))
	defer bob.Close()
	alice := mustDialWithJWT(t, addr, issueTenantToken(t, priv, "alice", "alice"))
	defer alice.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := bob.CreateTopic(ctx, sdk.TopicSpec{Name: "bob.beta", PartitionCount: 1}); err != nil {
		t.Fatalf("bob CreateTopic beta: %v", err)
	}

	// Act: alice asks for metadata on bob's topic.
	_, err = alice.PartitionsFor(ctx, "bob.beta")

	// Assert: unknown-topic — never Forbidden, which would leak the
	// topic's existence to the wrong tenant.
	if err == nil {
		t.Fatal("alice should not see bob's topic metadata")
	}
	if !proto.IsStatus(err, proto.StatusUnknownTopic) {
		t.Errorf("alice PartitionsFor(beta): got %v, want StatusUnknownTopic (no-leak reply)", err)
	}
}

func TestEmbed_AccountVisibility_UnauthenticatedBrokerIsUnaffected(t *testing.T) {
	// Arrange: no verifier → every Principal is Anonymous with
	// Account == ""; every topic is created with Account == "".
	// Behaviour must match pre-feature: everyone sees everything.
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0")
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
	if err := tr.CreateTopic(ctx, sdk.TopicSpec{Name: "shared", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	// Act
	topics, err := tr.ListTopics(ctx)
	if err != nil {
		t.Fatalf("ListTopics: %v", err)
	}
	n, err := tr.PartitionsFor(ctx, "shared")
	if err != nil {
		t.Fatalf("PartitionsFor: %v", err)
	}

	// Assert
	if !equalSets(topicNames(topics), []string{"shared"}) {
		t.Errorf("anonymous ListTopics: got %v, want [shared]", topicNames(topics))
	}
	if n != 1 {
		t.Errorf("anonymous partition count: got %d, want 1", n)
	}
}

func issueTenantToken(t *testing.T, priv []byte, subject, account string) []byte {
	t.Helper()
	return mustIssueJWT(t, priv, auth.Claims{
		Subject: subject,
		Account: account,
		Scopes:  []string{"admin:*", "produce:*", "consume:*"},
		Expires: time.Now().Add(time.Hour).Unix(),
	})
}

func topicNames(cfgs []proto.TopicConfig) []string {
	out := make([]string, len(cfgs))
	for i, c := range cfgs {
		out[i] = c.Name
	}
	return out
}

func equalSets(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	seen := make(map[string]struct{}, len(want))
	for _, s := range want {
		seen[s] = struct{}{}
	}
	for _, s := range got {
		if _, ok := seen[s]; !ok {
			return false
		}
	}
	return true
}
