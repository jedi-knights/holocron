// Pub/sub subcommand — M2 slice 6 of the multi-model expansion.
// Operator-facing CLI for the v12 ephemeral pub/sub tier: tree
// snapshots now; publish + subscribe helpers are a later addition
// once operators ask for them (sdk.PubSub* already covers programmatic
// use).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/jedi-knights/holocron/cli/internal/clienttls"
	"github.com/jedi-knights/holocron/sdk"
)

// runPubSub dispatches `pubsub <subcommand>`.
func runPubSub(args []string) error {
	if len(args) == 0 {
		return errors.New("pubsub: subcommand required (tree, publish)")
	}
	switch args[0] {
	case "tree":
		return runPubSubTree(args[1:])
	case "publish":
		return runPubSubPublish(args[1:])
	}
	return fmt.Errorf("pubsub: unknown subcommand %q", args[0])
}

// runPubSubPublish sends one message to the pub/sub tier with
// optional retain semantics. Payload is read from --payload or
// stdin so operators can pipe a JSON blob without quoting it on
// the command line.
func runPubSubPublish(args []string) error {
	fs := flag.NewFlagSet("pubsub publish", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	apiKey := fs.String("api-key", "", "API key for handshake")
	topic := fs.String("topic", "", "topic to publish to (required)")
	payload := fs.String("payload", "", "payload string; empty reads stdin until EOF")
	retain := fs.Bool("retain", false, "publish as retained — broker replays to every late subscriber")
	timeout := fs.Duration("timeout", 5*time.Second, "RPC timeout")
	tlsCfg := clienttls.RegisterFlags(fs)
	credFile := fs.String("credential-file", os.Getenv("HOLOCRON_CREDENTIAL_FILE"), "path to a JWT file (mutually exclusive with --api-key)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *topic == "" {
		return errors.New("pubsub publish: --topic is required")
	}

	body, err := readPayloadOrStdin(*payload)
	if err != nil {
		return err
	}

	cfg, err := tlsCfg()
	if err != nil {
		return err
	}
	opts, err := credentialOpts(*credFile, *apiKey, dialOpts(cfg)...)
	if err != nil {
		return err
	}
	tr, err := dial(*addr, opts...)
	if err != nil {
		return fmt.Errorf("dial %s: %w", *addr, err)
	}
	defer tr.Close()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	var delivered int32
	if *retain {
		delivered, err = sdk.PubSubPublishRetained(ctx, tr, *topic, body)
	} else {
		delivered, err = sdk.PubSubPublish(ctx, tr, *topic, body)
	}
	if err != nil {
		return fmt.Errorf("pubsub publish: %w", err)
	}
	fmt.Printf("delivered to %d %s\n", delivered, pluralSubscribers(delivered))
	return nil
}

// readPayloadOrStdin returns the flag value when non-empty; otherwise
// reads stdin to EOF so operators can pipe `cat file.json | ...`.
func readPayloadOrStdin(flagValue string) ([]byte, error) {
	if flagValue != "" {
		return []byte(flagValue), nil
	}
	stat, err := os.Stdin.Stat()
	if err != nil {
		return nil, fmt.Errorf("pubsub publish: stat stdin: %w", err)
	}
	if (stat.Mode() & os.ModeCharDevice) != 0 {
		// Attached to a terminal with no --payload — nothing to read.
		return nil, errors.New("pubsub publish: --payload is empty and stdin is a terminal; supply --payload or pipe data")
	}
	buf, err := io.ReadAll(os.Stdin)
	if err != nil {
		return nil, fmt.Errorf("pubsub publish: read stdin: %w", err)
	}
	return buf, nil
}

// runPubSubTree prints the current subscription tree + drop count.
// Filters are grouped by their first topic level for a tree-like
// display; the drop count surfaces how often slow subscribers lost
// messages (ADR-0011).
func runPubSubTree(args []string) error {
	fs := flag.NewFlagSet("pubsub tree", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	apiKey := fs.String("api-key", "", "API key for handshake")
	jsonOut := fs.Bool("json", false, "emit machine-readable JSON")
	timeout := fs.Duration("timeout", 5*time.Second, "RPC timeout")
	tlsCfg := clienttls.RegisterFlags(fs)
	credFile := fs.String("credential-file", os.Getenv("HOLOCRON_CREDENTIAL_FILE"), "path to a JWT file (mutually exclusive with --api-key)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := tlsCfg()
	if err != nil {
		return err
	}
	opts, err := credentialOpts(*credFile, *apiKey, dialOpts(cfg)...)
	if err != nil {
		return err
	}
	tr, err := dial(*addr, opts...)
	if err != nil {
		return fmt.Errorf("dial %s: %w", *addr, err)
	}
	defer tr.Close()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	snap, err := tr.PubSubTree(ctx)
	if err != nil {
		return fmt.Errorf("pubsub tree: %w", err)
	}

	if *jsonOut {
		return printJSON(snap)
	}
	printPubSubTree(snap)
	return nil
}

// printPubSubTree renders the snapshot as an indented tree grouped
// by first topic level. Example:
//
//	filters: 4
//	├── sensors
//	│   ├── +/temperature (2 subscribers)
//	│   └── +/humidity    (1 subscriber)
//	└── orders/#          (3 subscribers)
//	dropped: 0
func printPubSubTree(snap sdk.PubSubTreeSnapshot) {
	if len(snap.Filters) == 0 {
		fmt.Println("no active pub/sub subscriptions")
		fmt.Printf("dropped: %d\n", snap.DroppedTotal)
		return
	}
	fmt.Printf("filters: %d\n", len(snap.Filters))
	// Group by first level so related filters cluster together.
	type bucket struct {
		prefix  string
		filters []sdk.PubSubFilterInfo
	}
	buckets := make([]bucket, 0, len(snap.Filters))
	bucketIdx := map[string]int{}
	for _, f := range snap.Filters {
		prefix, _, _ := strings.Cut(f.Filter, "/")
		idx, ok := bucketIdx[prefix]
		if !ok {
			buckets = append(buckets, bucket{prefix: prefix})
			idx = len(buckets) - 1
			bucketIdx[prefix] = idx
		}
		buckets[idx].filters = append(buckets[idx].filters, f)
	}
	for i, b := range buckets {
		branch := "├──"
		if i == len(buckets)-1 {
			branch = "└──"
		}
		if len(b.filters) == 1 && b.filters[0].Filter == b.prefix {
			fmt.Printf("%s %s (%d %s)\n", branch, b.filters[0].Filter, b.filters[0].Count, pluralSubscribers(b.filters[0].Count))
			continue
		}
		fmt.Printf("%s %s\n", branch, b.prefix)
		for j, f := range b.filters {
			innerBranch := "├──"
			if j == len(b.filters)-1 {
				innerBranch = "└──"
			}
			indent := "│   "
			if i == len(buckets)-1 {
				indent = "    "
			}
			rest := strings.TrimPrefix(f.Filter, b.prefix+"/")
			if rest == f.Filter { // no '/' inside
				rest = f.Filter
			}
			fmt.Printf("%s%s %s (%d %s)\n", indent, innerBranch, rest, f.Count, pluralSubscribers(f.Count))
		}
	}
	fmt.Printf("dropped: %d\n", snap.DroppedTotal)
}

// pluralSubscribers picks the English plural form for the count.
func pluralSubscribers(n int32) string {
	if n == 1 {
		return "subscriber"
	}
	return "subscribers"
}
