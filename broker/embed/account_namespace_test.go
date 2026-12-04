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

// Second slice of multi-tenancy isolation (Wave 1): a tenant Principal
// can only create topics inside their own namespace. The prefix rule
// is "<account>.<name>" — enforced at the wire handler so internal
// broker bookkeeping (`__holocron_dedup`, `__holocron_offsets`) and
// operator-level embed callers still create raw names.
//
// Error shape: StatusForbidden with a message naming the required
// prefix. StatusInvalidRequest is reserved for malformed names
// (topic.nameRe rejects); StatusForbidden says "the name is well-formed
// but your account may not create it."

func TestEmbed_AccountNamespace_TenantMustPrefixWithAccount(t *testing.T) {
	// Arrange
	pub, priv := mustEd25519Keypair(t)
	b := embed.NewMemory()
	defer b.Close()
	addr, err := b.Listen("127.0.0.1:0", embed.WithAuthVerifier(auth.NewEd25519Verifier(pub)))
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	alice := mustDialWithJWT(t, addr, issueTenantToken(t, priv, "alice", "alice"))
	defer alice.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Act / Assert: the happy path — a topic inside alice's namespace.
	if err := alice.CreateTopic(ctx, sdk.TopicSpec{Name: "alice.events", PartitionCount: 1}); err != nil {
		t.Fatalf("CreateTopic(alice.events): %v", err)
	}

	tests := []struct {
		name  string
		topic string
	}{
		{name: "another tenant's namespace", topic: "bob.events"},
		{name: "unprefixed", topic: "events"},
		{name: "just the prefix with no suffix", topic: "alice"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Act
			err := alice.CreateTopic(ctx, sdk.TopicSpec{Name: tt.topic, PartitionCount: 1})
			// Assert
			if err == nil {
				t.Fatalf("CreateTopic(%q) should have been forbidden", tt.topic)
			}
			if !proto.IsStatus(err, proto.StatusForbidden) {
				t.Errorf("CreateTopic(%q): got %v, want StatusForbidden", tt.topic, err)
			}
		})
	}
}

func TestEmbed_AccountNamespace_UnauthenticatedBrokerIsUnaffected(t *testing.T) {
	// Arrange: no verifier → every Principal is Anonymous with
	// Account == ""; the prefix rule should not fire.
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

	// Act / Assert: an unprefixed name must still work.
	if err := tr.CreateTopic(ctx, sdk.TopicSpec{Name: "events", PartitionCount: 1}); err != nil {
		t.Errorf("anonymous CreateTopic(events): %v — namespace rule should not apply without auth", err)
	}
}
