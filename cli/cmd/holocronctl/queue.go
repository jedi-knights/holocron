// Queue subcommand — M1 slice 7 of the multi-model expansion.
// Operator-facing CLI for the v12 queue overlay: create, publish,
// consume (one-shot + loop), ack, nack, DLQ. Each subcommand owns
// its flag.FlagSet and shares the same auth + TLS flags as every
// other holocronctl command.
package main

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/jedi-knights/holocron/cli/internal/clienttls"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// runQueue dispatches `queue <subcommand>`.
func runQueue(args []string) error {
	if len(args) == 0 {
		return errors.New("queue: subcommand required (create | publish | consume | bind | unbind | bindings)")
	}
	switch args[0] {
	case "create":
		return runQueueCreate(args[1:])
	case "publish":
		return runQueuePublish(args[1:])
	case "consume":
		return runQueueConsume(args[1:])
	case "bind":
		return runQueueBind(args[1:])
	case "unbind":
		return runQueueUnbind(args[1:])
	case "bindings":
		return runQueueBindings(args[1:])
	}
	return fmt.Errorf("queue: unknown subcommand %q", args[0])
}

// runQueueCreate registers a new queue with optional visibility
// timeout, max delivery count, and dead-letter target. The DLQ must
// exist before the source queue is created — same rule
// broker/internal/queue enforces.
func runQueueCreate(args []string) error {
	fs := flag.NewFlagSet("queue create", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	apiKey := fs.String("api-key", "", "API key for handshake")
	name := fs.String("name", "", "queue name (required)")
	visibilityTimeout := fs.Duration("visibility-timeout", 0, "per-delivery timeout; 0 = no visibility timeout")
	maxDelivery := fs.Int("max-delivery", 0, "max deliveries before DLQ routing; 0 = no cap")
	dlq := fs.String("dlq", "", "dead-letter queue name (must already exist)")
	jsonOut := fs.Bool("json", false, "emit machine-readable JSON")
	timeout := fs.Duration("timeout", 5*time.Second, "RPC timeout")
	tlsCfg := clienttls.RegisterFlags(fs)
	credFile := fs.String("credential-file", os.Getenv("HOLOCRON_CREDENTIAL_FILE"), "path to a JWT file (mutually exclusive with --api-key)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *name == "" {
		return errors.New("queue create: --name is required")
	}
	if *maxDelivery < 0 {
		return fmt.Errorf("queue create: --max-delivery must be >= 0 (got %d)", *maxDelivery)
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
	if err := tr.QueueCreate(ctx, sdk.QueueCreateOptions{
		Name:              *name,
		VisibilityTimeout: *visibilityTimeout,
		MaxDeliveryCount:  int32(*maxDelivery),
		DeadLetterQueue:   *dlq,
	}); err != nil {
		if errors.Is(err, sdk.ErrQueueExists) {
			if *jsonOut {
				return printJSON(map[string]any{"queue": *name, "created": false, "existed": true})
			}
			fmt.Printf("queue %q already exists\n", *name)
			return nil
		}
		return fmt.Errorf("queue create %q: %w", *name, err)
	}
	if *jsonOut {
		return printJSON(map[string]any{"queue": *name, "created": true, "existed": false})
	}
	fmt.Printf("queue %q created\n", *name)
	return nil
}

// runQueuePublish appends one record to the named queue. Value is
// required; key is optional. For binary payloads use --value-b64.
func runQueuePublish(args []string) error {
	fs := flag.NewFlagSet("queue publish", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	apiKey := fs.String("api-key", "", "API key for handshake")
	name := fs.String("name", "", "queue name (required)")
	value := fs.String("value", "", "record value (required unless --value-b64 or --value-file)")
	valueB64 := fs.String("value-b64", "", "record value as base64 (for binary payloads)")
	valueFile := fs.String("value-file", "", "read record value from this file ('-' for stdin)")
	key := fs.String("key", "", "record key (optional)")
	delay := fs.Duration("delay", 0, "defer delivery by this duration (e.g. 30s, 15m; max 24h)")
	jsonOut := fs.Bool("json", false, "emit machine-readable JSON")
	timeout := fs.Duration("timeout", 5*time.Second, "RPC timeout")
	tlsCfg := clienttls.RegisterFlags(fs)
	credFile := fs.String("credential-file", os.Getenv("HOLOCRON_CREDENTIAL_FILE"), "path to a JWT file (mutually exclusive with --api-key)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *name == "" {
		return errors.New("queue publish: --name is required")
	}
	if *delay < 0 {
		return fmt.Errorf("queue publish: --delay must not be negative, got %s", *delay)
	}

	body, err := resolveRecordValue(*value, *valueB64, *valueFile)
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
	rec := proto.Record{Value: body}
	if *key != "" {
		rec.Key = []byte(*key)
	}
	var popts []sdk.PublishOption
	if *delay > 0 {
		popts = append(popts, sdk.WithDelay(*delay))
	}
	if err := tr.QueuePublish(ctx, *name, rec, popts...); err != nil {
		return fmt.Errorf("queue publish %q: %w", *name, err)
	}
	if *jsonOut {
		out := map[string]any{"queue": *name, "bytes": len(body)}
		if *delay > 0 {
			out["delayMs"] = delay.Milliseconds()
		}
		return printJSON(out)
	}
	fmt.Printf("published %d byte(s) to queue %q\n", len(body), *name)
	return nil
}

// runQueueConsume takes one message off the queue and prints it,
// then acks or nacks per the chosen flag. Default behavior is
// consume + ack; --nack keeps the message for redelivery and
// --no-ack leaves it inflight (useful for inspecting a message
// without changing state, though it will eventually redeliver on
// visibility timeout).
func runQueueConsume(args []string) error {
	fs := flag.NewFlagSet("queue consume", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	apiKey := fs.String("api-key", "", "API key for handshake")
	name := fs.String("name", "", "queue name (required)")
	consumer := fs.String("consumer", "holocronctl", "consumer identity recorded on the delivery")
	nack := fs.Bool("nack", false, "nack the delivery (return to queue for redelivery)")
	noAck := fs.Bool("no-ack", false, "leave the delivery inflight (will redeliver after visibility timeout)")
	jsonOut := fs.Bool("json", false, "emit machine-readable JSON")
	timeout := fs.Duration("timeout", 5*time.Second, "RPC timeout")
	tlsCfg := clienttls.RegisterFlags(fs)
	credFile := fs.String("credential-file", os.Getenv("HOLOCRON_CREDENTIAL_FILE"), "path to a JWT file (mutually exclusive with --api-key)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *name == "" {
		return errors.New("queue consume: --name is required")
	}
	if *nack && *noAck {
		return errors.New("queue consume: --nack and --no-ack are mutually exclusive")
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
	qc, err := sdk.NewQueueClient(tr, *name, *consumer)
	if err != nil {
		return fmt.Errorf("queue consume: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	d, err := qc.Consume(ctx)
	if err != nil {
		return fmt.Errorf("queue consume %q: %w", *name, err)
	}
	if d == nil {
		if *jsonOut {
			return printJSON(map[string]any{"queue": *name, "empty": true})
		}
		fmt.Printf("queue %q is empty\n", *name)
		return nil
	}
	// Finalise before printing so the operator is never surprised
	// by a message that appears consumed but was actually still
	// inflight at print time.
	action := "acked"
	switch {
	case *nack:
		if err := qc.Nack(ctx, d.ID); err != nil {
			return fmt.Errorf("queue nack: %w", err)
		}
		action = "nacked"
	case *noAck:
		action = "inflight"
	default:
		if err := qc.Ack(ctx, d.ID); err != nil {
			return fmt.Errorf("queue ack: %w", err)
		}
	}

	if *jsonOut {
		out := map[string]any{
			"queue":          *name,
			"delivery_id":    d.ID,
			"delivery_count": d.DeliveryCount,
			"consumer":       *consumer,
			"action":         action,
			"value_b64":      base64.StdEncoding.EncodeToString(d.Record.Value),
		}
		if len(d.Record.Key) > 0 {
			out["key_b64"] = base64.StdEncoding.EncodeToString(d.Record.Key)
		}
		if !d.DeadlineAt.IsZero() {
			out["deadline_at"] = d.DeadlineAt.Format(time.RFC3339Nano)
		}
		return printJSON(out)
	}
	fmt.Printf("queue=%q delivery=%d count=%d action=%s\n", *name, d.ID, d.DeliveryCount, action)
	if len(d.Record.Key) > 0 {
		fmt.Printf("  key: %q\n", d.Record.Key)
	}
	fmt.Printf("  value (%d bytes): %q\n", len(d.Record.Value), d.Record.Value)
	return nil
}

// resolveRecordValue returns the record body sourced from one of the
// three flag forms. At most one of value / valueB64 / valueFile may be
// supplied; missing all three is an error.
func resolveRecordValue(value, valueB64, valueFile string) ([]byte, error) {
	count := 0
	for _, s := range []string{value, valueB64, valueFile} {
		if s != "" {
			count++
		}
	}
	if count == 0 {
		return nil, errors.New("queue publish: one of --value, --value-b64, or --value-file is required")
	}
	if count > 1 {
		return nil, errors.New("queue publish: --value, --value-b64, and --value-file are mutually exclusive")
	}
	switch {
	case value != "":
		return []byte(value), nil
	case valueB64 != "":
		b, err := base64.StdEncoding.DecodeString(valueB64)
		if err != nil {
			return nil, fmt.Errorf("queue publish: decode --value-b64: %w", err)
		}
		return b, nil
	default:
		var r io.Reader
		if valueFile == "-" {
			r = os.Stdin
		} else {
			f, err := os.Open(valueFile)
			if err != nil {
				return nil, fmt.Errorf("queue publish: open --value-file: %w", err)
			}
			defer f.Close()
			r = f
		}
		return io.ReadAll(r)
	}
}

// bindingClient dials and adapts the transport to the binding surface,
// returning a close func the caller defers. Shared by the three
// binding subcommands, which differ only in the call they make.
func bindingClient(addr, credFile, apiKey string, tlsFlags func() (*tls.Config, error)) (*sdk.BindingClient, func(), error) {
	cfg, err := tlsFlags()
	if err != nil {
		return nil, nil, err
	}
	opts, err := credentialOpts(credFile, apiKey, dialOpts(cfg)...)
	if err != nil {
		return nil, nil, err
	}
	tr, err := dial(addr, opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	bc, err := sdk.NewBindingClient(tr)
	if err != nil {
		tr.Close()
		return nil, nil, err
	}
	return bc, func() { tr.Close() }, nil
}

// parseBindingKind maps the --kind flag onto the SDK kind. Direct is
// the default per ADR-0008.
func parseBindingKind(s string) (sdk.BindingKind, error) {
	switch s {
	case "direct":
		return sdk.BindingDirect, nil
	case "topic":
		return sdk.BindingTopic, nil
	default:
		return 0, fmt.Errorf("queue bind: --kind must be \"direct\" or \"topic\", got %q", s)
	}
}

// runQueueBind routes every pub/sub publish matching a pattern into a
// durable queue (ADR-0008). The queue must already exist.
func runQueueBind(args []string) error {
	fs := flag.NewFlagSet("queue bind", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	apiKey := fs.String("api-key", "", "API key for handshake")
	name := fs.String("name", "", "queue name to bind (required, must already exist)")
	pattern := fs.String("pattern", "", "topic pattern to bind (required)")
	kindFlag := fs.String("kind", "direct", "binding kind: direct (exact match) | topic (MQTT wildcards)")
	jsonOut := fs.Bool("json", false, "emit machine-readable JSON")
	timeout := fs.Duration("timeout", 5*time.Second, "RPC timeout")
	tlsCfg := clienttls.RegisterFlags(fs)
	credFile := fs.String("credential-file", os.Getenv("HOLOCRON_CREDENTIAL_FILE"), "path to a JWT file (mutually exclusive with --api-key)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *name == "" {
		return errors.New("queue bind: --name is required")
	}
	if *pattern == "" {
		return errors.New("queue bind: --pattern is required")
	}
	kind, err := parseBindingKind(*kindFlag)
	if err != nil {
		return err
	}

	bc, closeFn, err := bindingClient(*addr, *credFile, *apiKey, tlsCfg)
	if err != nil {
		return err
	}
	defer closeFn()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	if err := bc.Bind(ctx, *name, *pattern, kind); err != nil {
		return fmt.Errorf("queue bind %q -> %q: %w", *pattern, *name, err)
	}
	if *jsonOut {
		return printJSON(map[string]any{
			"bound":   true,
			"queue":   *name,
			"pattern": *pattern,
			"kind":    kind.String(),
		})
	}
	fmt.Printf("bound %q -> queue %q (%s)\n", *pattern, *name, kind)
	return nil
}

// runQueueUnbind detaches a (queue, pattern) binding.
func runQueueUnbind(args []string) error {
	fs := flag.NewFlagSet("queue unbind", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	apiKey := fs.String("api-key", "", "API key for handshake")
	name := fs.String("name", "", "queue name (required)")
	pattern := fs.String("pattern", "", "topic pattern to detach (required)")
	jsonOut := fs.Bool("json", false, "emit machine-readable JSON")
	timeout := fs.Duration("timeout", 5*time.Second, "RPC timeout")
	tlsCfg := clienttls.RegisterFlags(fs)
	credFile := fs.String("credential-file", os.Getenv("HOLOCRON_CREDENTIAL_FILE"), "path to a JWT file (mutually exclusive with --api-key)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *name == "" {
		return errors.New("queue unbind: --name is required")
	}
	if *pattern == "" {
		return errors.New("queue unbind: --pattern is required")
	}

	bc, closeFn, err := bindingClient(*addr, *credFile, *apiKey, tlsCfg)
	if err != nil {
		return err
	}
	defer closeFn()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	if err := bc.Unbind(ctx, *name, *pattern); err != nil {
		return fmt.Errorf("queue unbind %q from %q: %w", *pattern, *name, err)
	}
	if *jsonOut {
		return printJSON(map[string]any{"unbound": true, "queue": *name, "pattern": *pattern})
	}
	fmt.Printf("unbound %q from queue %q\n", *pattern, *name)
	return nil
}

// runQueueBindings lists every active binding.
func runQueueBindings(args []string) error {
	fs := flag.NewFlagSet("queue bindings", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	apiKey := fs.String("api-key", "", "API key for handshake")
	jsonOut := fs.Bool("json", false, "emit machine-readable JSON")
	timeout := fs.Duration("timeout", 5*time.Second, "RPC timeout")
	tlsCfg := clienttls.RegisterFlags(fs)
	credFile := fs.String("credential-file", os.Getenv("HOLOCRON_CREDENTIAL_FILE"), "path to a JWT file (mutually exclusive with --api-key)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	bc, closeFn, err := bindingClient(*addr, *credFile, *apiKey, tlsCfg)
	if err != nil {
		return err
	}
	defer closeFn()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	bindings, err := bc.Bindings(ctx)
	if err != nil {
		return fmt.Errorf("queue bindings: %w", err)
	}
	if *jsonOut {
		out := make([]map[string]any, 0, len(bindings))
		for _, b := range bindings {
			out = append(out, map[string]any{
				"queue":   b.Queue,
				"pattern": b.Pattern,
				"kind":    b.Kind.String(),
			})
		}
		return printJSON(map[string]any{"bindings": out})
	}
	if len(bindings) == 0 {
		fmt.Println("no bindings")
		return nil
	}
	fmt.Printf("%-24s %-28s %s\n", "QUEUE", "PATTERN", "KIND")
	for _, b := range bindings {
		fmt.Printf("%-24s %-28s %s\n", b.Queue, b.Pattern, b.Kind)
	}
	return nil
}
