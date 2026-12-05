package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jedi-knights/holocron/cli/internal/clienttls"
	"github.com/jedi-knights/holocron/connect"
	mirror "github.com/jedi-knights/holocron/connect/holocron"
	"github.com/jedi-knights/holocron/sdk"
)

// runMirror dispatches `mirror <subcommand>`:
//   - `start` (alias: `pull`) runs the SOURCE side — read from --from,
//     publish to --addr.
//   - `push` runs the SINK side — read from --addr, publish to --to.
//   - `status` enumerates running push mirrors visible on --addr as
//     consumer groups and prints their per-partition lag.
//
// `stop` is implicit: SIGINT/SIGTERM exits the running command.
func runMirror(args []string) error {
	if len(args) == 0 {
		return errors.New("mirror: subcommand required (start|push|status)")
	}
	switch args[0] {
	case "start", "pull":
		return runMirrorStart(args[1:])
	case "push":
		return runMirrorPush(args[1:])
	case "status":
		return runMirrorStatus(args[1:])
	}
	return fmt.Errorf("mirror: unknown subcommand %q", args[0])
}

// runMirrorStart runs a cross-cluster mirror: reads --topic from the
// remote broker at --from and publishes it onto --addr. Blocks until
// SIGINT/SIGTERM; prints records-mirrored on exit.
//
// Thin wrapper over connect/holocron.Source + a Connect Worker.
// Operators who don't want to write Go to set up a mirror get this
// as a one-liner:
//
//	holocronctl mirror start --addr local:9092 --from remote:9092 --topic events
func runMirrorStart(args []string) error {
	fs := flag.NewFlagSet("mirror start", flag.ContinueOnError)
	// Local side.
	addr := fs.String("addr", "127.0.0.1:9092", "local broker address (destination)")
	apiKey := fs.String("api-key", "", "API key for local-broker handshake")
	credFile := fs.String("credential-file", os.Getenv("HOLOCRON_CREDENTIAL_FILE"), "JWT path for local broker")
	tlsCfg := clienttls.RegisterFlags(fs)

	// Remote side.
	from := fs.String("from", "", "remote broker address (source) — required")
	fromAPIKey := fs.String("from-api-key", "", "API key for remote-broker handshake (defaults to --api-key)")
	fromCredFile := fs.String("from-credential-file", os.Getenv("HOLOCRON_FROM_CREDENTIAL_FILE"), "JWT path for remote broker (defaults to --credential-file)")

	// Mirror config.
	topic := fs.String("topic", "", "topic to mirror (required)")
	target := fs.String("target", "", "destination topic name on --addr (defaults to --topic)")
	tasks := fs.Int("tasks", 0, "max tasks the source produces (0 = one per remote partition)")
	name := fs.String("name", "", "connector name + offset namespace (defaults to 'mirror-<topic>')")

	// Observability.
	statsInterval := fs.Duration("stats-interval", 10*time.Second, "how often to print mirror progress (0 = never)")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if *from == "" {
		return errors.New("mirror start: --from is required")
	}
	if *topic == "" {
		return errors.New("mirror start: --topic is required")
	}
	if *tasks < 0 {
		return errors.New("mirror start: --tasks must be >= 0")
	}

	cfg, err := tlsCfg()
	if err != nil {
		return err
	}

	// Dial the local broker.
	localOpts, err := credentialOpts(*credFile, *apiKey, dialOpts(cfg)...)
	if err != nil {
		return err
	}
	tr, err := dial(*addr, localOpts...)
	if err != nil {
		return fmt.Errorf("dial local %s: %w", *addr, err)
	}
	defer tr.Close()

	// Resolve remote credential (falls back to local flags).
	remoteCred, err := resolveMirrorRemoteCredential(*fromCredFile, *credFile, *fromAPIKey, *apiKey)
	if err != nil {
		return fmt.Errorf("remote credential: %w", err)
	}

	connectorName := *name
	if connectorName == "" {
		connectorName = "mirror-" + *topic
	}

	src := mirror.NewSource(mirror.SourceConfig{
		Name:       connectorName,
		Addr:       *from,
		Credential: remoteCred,
		// Same TLS config applies to both ends — the v1 shape
		// assumes same-cert infra. Per-side TLS flags are a
		// follow-up when operators show up with mismatched trust
		// stores.
		TLSConfig:   cfg,
		SourceTopic: *topic,
		TargetTopic: *target,
	})

	// Connect worker runs on the LOCAL broker.
	w, err := connect.NewWorker(tr)
	if err != nil {
		return fmt.Errorf("connect worker: %w", err)
	}
	maxTasks := *tasks
	if maxTasks == 0 {
		// A generous ceiling: the Source caps at the remote
		// partition count, so 1024 just means "as many as the
		// remote has."
		maxTasks = 1024
	}
	if err := w.AddSource(src, maxTasks); err != nil {
		return fmt.Errorf("AddSource: %w", err)
	}

	// SIGINT/SIGTERM cancel the context the worker runs under.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	fmt.Fprintf(os.Stderr, "mirror %s/%s → %s/%s — started; press Ctrl-C to stop\n",
		*from, *topic, *addr, firstNonEmpty(*target, *topic))
	if err := w.Start(ctx); err != nil {
		return fmt.Errorf("start: %w", err)
	}

	// Progress ticker. Reads the Worker's Stats slice, filters the
	// one source we added, prints running record counts.
	var ticker *time.Ticker
	if *statsInterval > 0 {
		ticker = time.NewTicker(*statsInterval)
		defer ticker.Stop()
	}
	for {
		select {
		case sig := <-sigCh:
			fmt.Fprintf(os.Stderr, "\nmirror: received %s — shutting down\n", sig)
			cancel()
			if err := w.Stop(); err != nil {
				return fmt.Errorf("stop: %w", err)
			}
			printMirrorFinalStats(w, connectorName)
			return nil
		case <-tickerC(ticker):
			printMirrorProgress(w, connectorName)
			printMirrorLag(ctx, src)
		}
	}
}

// runMirrorPush runs a cross-cluster mirror in the SINK direction:
// reads --topic from the local broker at --addr and publishes it to
// the remote broker at --to. Blocks until SIGINT/SIGTERM; prints
// records-mirrored on exit.
//
// Thin wrapper over connect/holocron.Sink + a Connect Worker. The
// Worker's consumer group lives on the local broker; its
// coordinator spreads partitions across --tasks sink tasks, each of
// which owns its own producer against the remote.
//
//	holocronctl mirror push --addr local:9092 --to remote:9092 --topic events
func runMirrorPush(args []string) error {
	fs := flag.NewFlagSet("mirror push", flag.ContinueOnError)
	// Local side (source of the push).
	addr := fs.String("addr", "127.0.0.1:9092", "local broker address (source)")
	apiKey := fs.String("api-key", "", "API key for local-broker handshake")
	credFile := fs.String("credential-file", os.Getenv("HOLOCRON_CREDENTIAL_FILE"), "JWT path for local broker")
	tlsCfg := clienttls.RegisterFlags(fs)

	// Remote side (destination of the push).
	to := fs.String("to", "", "remote broker address (destination) — required")
	toAPIKey := fs.String("to-api-key", "", "API key for remote-broker handshake (defaults to --api-key)")
	toCredFile := fs.String("to-credential-file", os.Getenv("HOLOCRON_TO_CREDENTIAL_FILE"), "JWT path for remote broker (defaults to --credential-file)")

	// Mirror config.
	topic := fs.String("topic", "", "topic to mirror (required)")
	target := fs.String("target", "", "destination topic name on --to (defaults to --topic)")
	tasks := fs.Int("tasks", 1, "sink tasks (share the local consumer group's partition load)")
	name := fs.String("name", "", "connector name + local group ID (defaults to 'mirror-push-<topic>')")

	// Producer throughput knobs.
	linger := fs.Duration("linger", 0, "sdk.Producer linger window on the remote producer (0 = per-record sync)")
	maxInFlight := fs.Int("max-in-flight", 0, "cap on concurrent remote Produce RPCs (0 = order-preserving, 1-at-a-time)")

	// Observability.
	statsInterval := fs.Duration("stats-interval", 10*time.Second, "how often to print mirror progress (0 = never)")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if *to == "" {
		return errors.New("mirror push: --to is required")
	}
	if *topic == "" {
		return errors.New("mirror push: --topic is required")
	}
	if *tasks <= 0 {
		return errors.New("mirror push: --tasks must be > 0")
	}

	cfg, err := tlsCfg()
	if err != nil {
		return err
	}

	// Dial the local broker.
	localOpts, err := credentialOpts(*credFile, *apiKey, dialOpts(cfg)...)
	if err != nil {
		return err
	}
	tr, err := dial(*addr, localOpts...)
	if err != nil {
		return fmt.Errorf("dial local %s: %w", *addr, err)
	}
	defer tr.Close()

	remoteCred, err := resolveMirrorRemoteCredential(*toCredFile, *credFile, *toAPIKey, *apiKey)
	if err != nil {
		return fmt.Errorf("remote credential: %w", err)
	}

	connectorName := *name
	if connectorName == "" {
		connectorName = "mirror-push-" + *topic
	}

	sink := mirror.NewSink(mirror.SinkConfig{
		Name:        connectorName,
		Addr:        *to,
		Credential:  remoteCred,
		TLSConfig:   cfg,
		SourceTopic: *topic,
		TargetTopic: *target,
		Linger:      *linger,
		MaxInFlight: *maxInFlight,
	})

	w, err := connect.NewWorker(tr)
	if err != nil {
		return fmt.Errorf("connect worker: %w", err)
	}
	if err := w.AddSink(sink, *tasks); err != nil {
		return fmt.Errorf("AddSink: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	fmt.Fprintf(os.Stderr, "mirror push %s/%s → %s/%s — started; press Ctrl-C to stop\n",
		*addr, *topic, *to, firstNonEmpty(*target, *topic))
	if err := w.Start(ctx); err != nil {
		return fmt.Errorf("start: %w", err)
	}

	var ticker *time.Ticker
	if *statsInterval > 0 {
		ticker = time.NewTicker(*statsInterval)
		defer ticker.Stop()
	}
	for {
		select {
		case sig := <-sigCh:
			fmt.Fprintf(os.Stderr, "\nmirror push: received %s — shutting down\n", sig)
			cancel()
			if err := w.Stop(); err != nil {
				return fmt.Errorf("stop: %w", err)
			}
			printMirrorFinalStats(w, connectorName)
			return nil
		case <-tickerC(ticker):
			printMirrorProgress(w, connectorName)
			printSinkProgress(sink)
		}
	}
}

// runMirrorStatus enumerates push-side mirrors visible on the local
// broker as consumer groups and prints their per-partition lag.
//
// Push mirrors are observable this way because mirror.Sink runs its
// consumer-group machinery on the local broker; the default group
// naming convention (mirror-push-<topic>, from `holocronctl mirror
// push`) is what we filter on. Pull mirrors have no local-broker
// trace to enumerate from — they Assign remote partitions and
// publish into local topics, both of which are indistinguishable
// from any other producer traffic once the records land.
//
// Operators who run their own custom-named push mirrors can pass
// --prefix to match a different naming convention.
func runMirrorStatus(args []string) error {
	fs := flag.NewFlagSet("mirror status", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	apiKey := fs.String("api-key", "", "API key for handshake")
	credFile := fs.String("credential-file", os.Getenv("HOLOCRON_CREDENTIAL_FILE"), "JWT path (mutually exclusive with --api-key)")
	tlsCfg := clienttls.RegisterFlags(fs)
	prefix := fs.String("prefix", "mirror-push-", "consumer-group name prefix to match (empty = all groups)")
	jsonOut := fs.Bool("json", false, "emit machine-readable JSON")
	timeout := fs.Duration("timeout", 5*time.Second, "RPC timeout")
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
	groups, err := tr.ListGroups(ctx)
	if err != nil {
		return fmt.Errorf("ListGroups: %w", err)
	}

	type mirrorEntry struct {
		Group     string `json:"group"`
		Topic     string `json:"topic"`
		Partition int32  `json:"partition"`
		Committed int64  `json:"committed"`
		HighWater int64  `json:"high_water"`
		Lag       int64  `json:"lag"`
	}
	var out []mirrorEntry
	var matched int
	for _, g := range groups {
		if *prefix != "" && !strings.HasPrefix(g.Name, *prefix) {
			continue
		}
		matched++
		offs, err := tr.ListGroupOffsets(ctx, g.Name)
		if err != nil {
			return fmt.Errorf("ListGroupOffsets %q: %w", g.Name, err)
		}
		for _, e := range offs {
			out = append(out, mirrorEntry{
				Group:     g.Name,
				Topic:     e.Topic,
				Partition: e.Partition,
				Committed: e.Committed,
				HighWater: e.HighWater,
				Lag:       lagOf(e.Committed, e.HighWater),
			})
		}
	}

	if *jsonOut {
		return printJSON(out)
	}
	if matched == 0 {
		if *prefix == "" {
			fmt.Printf("(no consumer groups on %s)\n", *addr)
		} else {
			fmt.Printf("(no groups on %s matching prefix %q)\n", *addr, *prefix)
		}
		return nil
	}
	currentGroup := ""
	for _, e := range out {
		if e.Group != currentGroup {
			fmt.Printf("mirror %s\n", e.Group)
			currentGroup = e.Group
		}
		fmt.Printf("  %s/%d\tcommitted=%d\thigh-water=%d\tlag=%d\n",
			e.Topic, e.Partition, e.Committed, e.HighWater, e.Lag)
	}
	return nil
}

// resolveMirrorRemoteCredential picks the remote credential with the
// usual precedence (explicit flag > env var > fallback to local).
// Both halves may legitimately share the same auth if one tenant
// controls both clusters, so defaulting the remote to the local
// flags is the ergonomic path for the common case. The
// "--from-*/--to-*" naming depends on direction; the helper is
// agnostic — the caller names the flags.
func resolveMirrorRemoteCredential(remoteCredFile, localCredFile, remoteAPIKey, localAPIKey string) (sdk.Credential, error) {
	credFile := remoteCredFile
	if credFile == "" {
		credFile = localCredFile
	}
	apiKey := remoteAPIKey
	if apiKey == "" {
		apiKey = localAPIKey
	}
	if credFile != "" && apiKey != "" {
		return sdk.Credential{}, errors.New("remote api-key is mutually exclusive with remote credential-file")
	}
	if credFile != "" {
		body, err := os.ReadFile(credFile)
		if err != nil {
			return sdk.Credential{}, fmt.Errorf("read %s: %w", credFile, err)
		}
		return sdk.Credential{Kind: sdk.CredentialJWT, Bytes: body}, nil
	}
	if apiKey != "" {
		return sdk.Credential{Kind: sdk.CredentialAPIKey, Bytes: []byte(apiKey)}, nil
	}
	// Anonymous.
	return sdk.Credential{}, nil
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func tickerC(t *time.Ticker) <-chan time.Time {
	if t == nil {
		return nil
	}
	return t.C
}

func printMirrorProgress(w *connect.Worker, connectorName string) {
	for _, s := range w.Stats() {
		if s.Connector != connectorName {
			continue
		}
		fmt.Fprintf(os.Stderr, "mirror %s task=%d records=%d bytes=%d\n",
			connectorName, s.TaskIndex, s.Records, s.Bytes)
	}
}

// printSinkProgress emits the sink's per-task publish counters
// alongside the worker's own records/bytes summary. Published and
// AsyncErrors come from the underlying sdk.Producer; Pending is the
// batcher queue depth. Symmetric with printMirrorLag on the pull
// side — one per --stats-interval tick.
func printSinkProgress(sink *mirror.Sink) {
	for _, r := range sink.Progress() {
		fmt.Fprintf(os.Stderr, "mirror push task=%d published=%d async-errors=%d pending=%d\n",
			r.TaskIndex, r.Published, r.AsyncErrors, r.Pending)
	}
}

// printMirrorLag calls Source.Lag for a per-partition snapshot of
// how far behind the mirror is against the remote's current
// high-water. One HighWater RPC per partition — fine on a
// --stats-interval cadence, cheap compared to the publish stream.
// A short per-call timeout keeps a stalled remote from blocking
// the whole progress loop.
func printMirrorLag(ctx context.Context, src *mirror.Source) {
	lagCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	reports, err := src.Lag(lagCtx)
	if err != nil {
		// Transient remote errors shouldn't kill the mirror —
		// just note and move on.
		fmt.Fprintf(os.Stderr, "mirror lag: %v\n", err)
		return
	}
	for _, r := range reports {
		fmt.Fprintf(os.Stderr, "mirror lag p=%d remote-hw=%d last-off=%d lag=%d\n",
			r.Partition, r.RemoteHW, r.LastOffset, r.Lag)
	}
}

func printMirrorFinalStats(w *connect.Worker, connectorName string) {
	var records, bytes int64
	for _, s := range w.Stats() {
		if s.Connector != connectorName {
			continue
		}
		records += s.Records
		bytes += s.Bytes
	}
	fmt.Fprintf(os.Stderr, "mirror %s stopped — records=%d bytes=%d\n",
		connectorName, records, bytes)
}
