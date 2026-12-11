// End-to-end smoke test for the Holocron ↔ external-OIDC integration.
//
// Creates a topic, produces N records, then consumes them back — all
// using JWTs minted by an external OAuth 2.0 authorization server via
// RFC 6749 §4.4 client_credentials + RFC 8707 resource indicator.
//
// Every connect fetches a fresh credential through sdk/oidc.Source,
// which mints or hands back a cached token from the configured issuer
// (identity-platform-go's /oauth/token in the reference deployment).
// A clean exit means the whole chain — issuer → JWKS fetch → broker
// verifier → authorizer → topic + per-op RPCs — works for this
// client's registered scopes.
//
// Required env:
//
//	HOLOCRON_WIRE_ADDR          Broker wire address (default localhost:9092)
//	HOLOCRON_OAUTH_TOKEN_URL    e.g. https://jk-auth-server.fly.dev/oauth/token
//	HOLOCRON_OAUTH_CLIENT_ID    OAuth client_id registered at the issuer
//	HOLOCRON_OAUTH_CLIENT_SECRET OAuth client_secret (never echoed)
//	HOLOCRON_OAUTH_RESOURCE     Resource indicator — must equal the broker's
//	                            HOLOCRON_AUTH_EXPECTED_AUDIENCE
//	HOLOCRON_OAUTH_SCOPES       Comma- or space-delimited OAuth scope list.
//	                            For this demo the client needs at minimum
//	                            admin:<topic>, produce:<topic>, consume:<topic>.
//
// Optional env:
//
//	HOLOCRON_TOPIC          Topic name (default smoke-test-YYYYMMDDHHMMSS)
//	HOLOCRON_PARTITIONS     Partition count (default 1)
//	HOLOCRON_RECORDS        Records to produce (default 5)
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
	holocronnet "github.com/jedi-knights/holocron/sdk/net"
	"github.com/jedi-knights/holocron/sdk/oidc"
)

func main() {
	if err := run(); err != nil {
		log.Fatalf("oidc-roundtrip: %v", err)
	}
	log.Println("oidc-roundtrip: PASS")
}

func run() error {
	wireAddr := envOr("HOLOCRON_WIRE_ADDR", "localhost:9092")
	tokenURL := mustEnv("HOLOCRON_OAUTH_TOKEN_URL")
	clientID := mustEnv("HOLOCRON_OAUTH_CLIENT_ID")
	clientSecret := mustEnv("HOLOCRON_OAUTH_CLIENT_SECRET")
	resource := mustEnv("HOLOCRON_OAUTH_RESOURCE")
	scopes := splitScopes(mustEnv("HOLOCRON_OAUTH_SCOPES"))
	topic := envOr("HOLOCRON_TOPIC", "smoke-test-"+time.Now().UTC().Format("20060102T150405"))
	partitions := envInt("HOLOCRON_PARTITIONS", 1)
	recordCount := envInt("HOLOCRON_RECORDS", 5)

	// The CLIENT_SECRET only ever lives in env — avoid printing it,
	// and don't accept it on argv where ps would expose it.
	log.Printf("wire: %s  token-url: %s  resource: %s", wireAddr, tokenURL, resource)
	log.Printf("client: %s  scopes: %v", clientID, scopes)
	log.Printf("topic: %s (%d partition(s)) · %d records", topic, partitions, recordCount)

	src, err := oidc.NewSource(oidc.Options{
		TokenURL:     tokenURL,
		ClientID:     clientID,
		ClientSecret: clientSecret,
		Resource:     resource,
		Scopes:       scopes,
	})
	if err != nil {
		return fmt.Errorf("configure OIDC source: %w", err)
	}

	tr, err := holocronnet.Dial(wireAddr,
		holocronnet.WithCredentialSource(src),
		holocronnet.WithClientID("oidc-roundtrip"),
	)
	if err != nil {
		return fmt.Errorf("dial broker: %w", err)
	}
	defer func() { _ = tr.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Create the topic. The first RPC also triggers the OIDC fetch.
	if err := tr.CreateTopic(ctx, sdk.TopicSpec{Name: topic, PartitionCount: int32(partitions)}); err != nil {
		if !errors.Is(err, sdk.ErrTopicExists) {
			return fmt.Errorf("create topic %q: %w", topic, err)
		}
		log.Printf("topic %q already exists — reusing", topic)
	} else {
		log.Printf("created topic %q", topic)
	}

	// Produce records, remembering the offsets so the consumer can
	// verify the broker returned exactly what the producer sent.
	p, err := sdk.NewProducer(tr)
	if err != nil {
		return fmt.Errorf("new producer: %w", err)
	}
	defer func() { _ = p.Close() }()

	type sent struct {
		partition int32
		offset    int64
		key       string
		value     string
	}
	produced := make([]sent, 0, recordCount)
	for i := 0; i < recordCount; i++ {
		key := fmt.Sprintf("k-%d", i)
		value := fmt.Sprintf("v-%d (ts=%d)", i, time.Now().UnixNano())
		off, err := p.Send(ctx, topic, proto.Record{
			Key:   []byte(key),
			Value: []byte(value),
		})
		if err != nil {
			return fmt.Errorf("produce record %d: %w", i, err)
		}
		produced = append(produced, sent{partition: 0, offset: off, key: key, value: value})
	}
	log.Printf("produced %d record(s)", len(produced))

	// Consume them back using explicit partition assignment — no
	// consumer group needed for a smoke test, and Assign is the
	// deterministic shape (start exactly at the first produced
	// offset, read exactly the records this run wrote).
	c, err := sdk.NewConsumer(tr)
	if err != nil {
		return fmt.Errorf("new consumer: %w", err)
	}
	defer func() { _ = c.Close() }()

	if err := c.Assign(ctx, proto.PartitionRef{Topic: topic, Index: 0}, produced[0].offset); err != nil {
		return fmt.Errorf("assign partition 0: %w", err)
	}

	got := make([]sent, 0, recordCount)
	for len(got) < recordCount {
		recs, err := c.Poll(ctx, 16)
		if err != nil {
			return fmt.Errorf("poll: %w", err)
		}
		for _, r := range recs {
			got = append(got, sent{partition: 0, offset: r.Offset, key: string(r.Key), value: string(r.Value)})
			if len(got) == recordCount {
				break
			}
		}
	}
	log.Printf("consumed %d record(s)", len(got))

	// Compare producer-view vs consumer-view strictly — any mismatch
	// means the broker is not round-tripping the payload.
	for i := range produced {
		p, g := produced[i], got[i]
		if p.offset != g.offset || p.key != g.key || p.value != g.value {
			return fmt.Errorf("record %d mismatch:\n  produced: offset=%d key=%q value=%q\n  consumed: offset=%d key=%q value=%q",
				i, p.offset, p.key, p.value, g.offset, g.key, g.value)
		}
	}

	return nil
}

func mustEnv(name string) string {
	v := os.Getenv(name)
	if v == "" {
		log.Fatalf("oidc-roundtrip: %s is required", name)
	}
	return v
}

func envOr(name, dflt string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return dflt
}

func envInt(name string, dflt int) int {
	v := os.Getenv(name)
	if v == "" {
		return dflt
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		log.Fatalf("oidc-roundtrip: %s=%q is not an integer", name, v)
	}
	return n
}

// splitScopes accepts either a comma-delimited or a space-delimited
// list. Space-delimited matches the OAuth wire representation (the
// Source joins with spaces internally); comma-delimited is friendlier
// in shell env assignments.
func splitScopes(s string) []string {
	s = strings.ReplaceAll(s, ",", " ")
	return strings.Fields(s)
}
