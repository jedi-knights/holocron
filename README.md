# Holocron

A Go-native message broker for streams of events — your services publish records, Holocron stores them in order on disk, and any number of consumers read them back at their own pace. One binary. No JVM, no ZooKeeper, no operator.

![Maturity](https://img.shields.io/badge/maturity-alpha-yellow)
![Go](https://img.shields.io/badge/go-1.23+-00ADD8?logo=go)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

> **Status:** Alpha. The [wire v1 protocol](docs/wire-v1.md) is frozen — fields and byte values will not be recycled, and the four SDKs (Go, [Python](https://github.com/jedi-knights/holocron-python), [TypeScript](https://github.com/jedi-knights/holocron-typescript), [.NET](https://github.com/jedi-knights/holocron-dotnet)) track it. The on-disk segment format and the Go `embed` / `holocronctl` surfaces may still change before v1.0, and Wave 4 distribution + Wave 5 hardening gaps remain — see the [Roadmap](docs/roadmap.md).

## Table of contents

- [Overview](#overview)
- [Why Holocron?](#why-holocron)
- [Features](#features)
- [Requirements](#requirements)
- [Installation](#installation)
- [Usage](#usage)
- [Configuration](#configuration)
- [Development](#development)
- [Documentation](#documentation)
- [Contributing](#contributing)
- [License](#license)

## Overview

Modern applications are usually a handful of services that need to tell each other when things happen — *user signed up*, *order placed*, *sensor reading recorded*. Sending those messages reliably, in order, without losing them when a receiver is busy or restarting, is the job of a **message broker**.

Holocron is one such broker. A **producer** appends records (key + value bytes) to a named **topic**. The broker writes them to disk in arrival order. One or more **consumers** read those records back at whatever pace they want, can rewind to any past position, and a brand-new consumer can replay the entire history from the beginning. The producer never needs to know who is listening, and a slow consumer can't slow the producer down.

```
  producers ──▶  [ topic: orders ──▶ partition 0 ──▶ disk ]  ──▶  consumers
                                  └▶ partition 1 ──▶ disk ─┘
                                  └▶ partition 2 ──▶ disk ─┘
```

This shape — an append-only, replayable, partitioned log of events — is called a **distributed log**. It's the same category as **Apache Kafka**, **Redpanda**, and the JetStream layer of **NATS**. See [Why Holocron?](#why-holocron) below for how it differs from those.

New to brokers, topics, and consumer groups? Read [**What is event-driven architecture?**](docs/eda.md) first — it's a 10-minute primer.

## Why Holocron?

Three reasons to pick Holocron over the alternatives:

- **Operationally simple.** One Go binary. No JVM, no ZooKeeper-or-KRaft, no operator, no sidecar. Drop it on a host and it runs. Same shape as NATS JetStream.
- **Real per-partition ordering.** Strict ordering is a broker primitive, not publisher-side hashing. Records with the same key always land on the same partition and stay in order. NATS JetStream's truncation behaviour ([Jepsen 2.12.1](https://jepsen.io/analyses/nats-2.12.1)) is the bug you don't get here.
- **Kafka-shaped where it matters, smaller where it doesn't.** Topics, partitions, offsets, segments, consumer groups, replication, schema registry, stream-processing DSL, connector framework — all the Kafka primitives you actually use, in a project small enough to read end-to-end.

For the full feature matrix and when-to-pick-what guidance against Kafka, NATS JetStream, Redpanda, WarpStream, and Pulsar, see [**Holocron vs the alternatives**](docs/comparison.md).

## Features

What's shipped today:

- Topics, partitions, per-partition strict ordering, replayable consumers
- Disk-backed segmented log with sparse offset index, atomic recovery, time + size retention
- Network wire protocol (TCP, length-prefixed binary framing) with full `produce` / `fetch` / `metadata` / `commit` / `create-topic` opcodes; stable [wire v1 contract](docs/wire-v1.md)
- Consumer groups with range-assignment rebalancing
- Multi-node clusters with Raft leader election and replication (`--cluster`)
- TLS — server, optional or required mTLS for clients, mandatory mTLS for inter-node Raft; cert hot-reload on `SIGHUP`
- **Auth + ACLs** — JWT credentials (operator-held Ed25519 issuer *or* external OIDC via JWKS, e.g. identity-platform-go / Auth0 / Keycloak), scoped per-topic authorization (produce / consume / admin), denylist with SIGHUP reload (Ed25519 path), `holocronctl auth issue` / `inspect`
- **Multi-tenancy** — account-scoped topics, per-account produce/fetch quotas, per-account topic + partition caps, per-account on-disk bytes cap
- Idempotent producer with persistent broker-side dedup
- Connect-style source/sink connector framework with reference connectors
- **Mirror streams** — cross-cluster pull + push replication via `connect` pair, `holocronctl mirror start|push|status`, end-to-end TLS + JWT
- **KV store + Object store** — layered on compacted / chunked topics with the same get/put/watch shape JetStream users expect (in-process + network)
- Optional schema registry (Confluent-shape HTTP API)
- Stream-processing DSL with stateful operators, windows, joins
- `holocronctl` operator CLI with full inspection + management surface, `--json` everywhere
- **Read-only inspection API** (`holocrond --admin-listen :9094`) — JSON over HTTP under `/api/v1`: topics and watermarks, message pages, consumer groups with lag, and connected clients. GET-only by construction, account-scoped, and gated on the `admin` JWT scope; it refuses to start unauthenticated unless you say so explicitly. Built for out-of-tree dashboards — see the [operator guide](docs/operator-guide.md#inspection-api).
- **Queue model** — competing-consumer queues overlaid on the durable log (ADR-0003): visibility timeout, delivery counts, dead-letter routing, AMQP-style link credit, and **per-message delivery delay** (`sdk.WithDelay`, `holocronctl queue publish --delay 15m`) for the SQS `DelaySeconds` shape. A deferred record is durable the instant `Publish` returns, survives restart with its remaining window intact, and does not head-of-line block records published after it.
- **Ordered queues** — **per-group delivery affinity** (`sdk.WithMessageGroup`, the reserved `holocron.queue.group` header from any SDK, `holocronctl queue publish --group cust-7`) gives the SQS FIFO `MessageGroupId` guarantee: strict in-order delivery within a group under competing consumers, parallel delivery across groups, affinity persisted in the queue WAL so a restart cannot silently downgrade an ordered queue to an unordered one. Ungrouped records on the same queue are unaffected and pay nothing. Which tier to order in — log topic with a keyed partitioner, or queue message group — is answered in [`docs/ordering.md`](docs/ordering.md).
- **Lightweight pub/sub tier** — in-memory subject router with MQTT-style `+` / `#` wildcards, retained messages, QoS 0/1, and durable sessions
- MQTT 5.0 wire adapter (`holocrond --mqtt-listen :1883`): QoS 0/1/2, retained messages, shared subscriptions, session takeover, Will messages (with delay), topic alias, property pass-through, `$SYS/broker/*` observability per Section 4.7.2, TLS, `UserName`/`Password` auth via `--mqtt-credentials-file` — compliant client libraries (Paho, mosquitto's clients, HiveMQ) connect without translation. See [docs/multimodel/roadmap.md](docs/multimodel/roadmap.md#milestone-4--mqtt-50-wire-adapter) for the slice-by-slice compliance surface.
- SDKs beyond Go — hand-written against the stable v1 wire protocol, same semantics as the in-tree Go SDK:
  - [**holocron-python**](https://github.com/jedi-knights/holocron-python) — Python
  - [**holocron-typescript**](https://github.com/jedi-knights/holocron-typescript) — TypeScript
  - [**holocron-dotnet**](https://github.com/jedi-knights/holocron-dotnet) — .NET

For what's coming next (Jepsen reports, published benchmarks, zero-copy fetch, per-partition Raft when needed), see the [Roadmap](docs/roadmap.md).

## Requirements

- Go **1.23 or newer**

## Installation

```bash
git clone https://github.com/jedi-knights/holocron.git
cd holocron
make build
```

This produces `bin/holocrond` (broker daemon) and `bin/holocronctl` (operator CLI).

For the SDK only:

```bash
go get github.com/jedi-knights/holocron/sdk@latest
```

## Usage

### 60-second quickstart in Go

Embed the broker in your own program — no daemon, no ports:

```go
package main

import (
    "context"
    "fmt"

    "github.com/jedi-knights/holocron/broker/embed"
    "github.com/jedi-knights/holocron/proto"
    "github.com/jedi-knights/holocron/sdk"
)

func main() {
    b := embed.NewMemory()
    defer b.Close()

    _ = b.CreateTopic(embed.TopicSpec{Name: "events", PartitionCount: 4})

    p, _ := sdk.NewProducer(b.Transport())
    defer p.Close()
    offset, _ := p.Send(context.Background(), "events", proto.Record{
        Key:   []byte("user-42"),
        Value: []byte(`{"action":"login"}`),
    })
    fmt.Println("produced at offset", offset)

    c, _ := sdk.NewConsumer(b.Transport())
    defer c.Close()
    _ = c.Subscribe(context.Background(), "events", 0)
    records, _ := c.Poll(context.Background(), 32)
    for _, r := range records {
        fmt.Printf("consumed: key=%s value=%s\n", r.Key, r.Value)
    }
}
```

### Run a standalone broker

```bash
./bin/holocrond --memory --listen 127.0.0.1:9092
```

For producer + consumer connecting over the network, consumer groups, stream processing, TLS, and the bundled `examples/` walkthroughs, see [**Integrating Holocron in Go**](docs/integration-go.md).

For non-Go projects: Python, TypeScript, and .NET are supported via the sibling [**holocron-python**](https://github.com/jedi-knights/holocron-python), [**holocron-typescript**](https://github.com/jedi-knights/holocron-typescript), and [**holocron-dotnet**](https://github.com/jedi-knights/holocron-dotnet) SDKs, and MQTT 5.0 clients work out of the box. See [**Integrating from non-Go projects**](docs/integration-other-languages.md) for the full matrix and roadmap.

## Configuration

The daemon reads each setting from a flag, with a `HOLOCRON_*` environment variable as fallback. The most important ones:

| Variable | Default | Purpose |
|---|---|---|
| `HOLOCRON_DATA_DIR` | `/var/lib/holocron` | Disk-backed storage location. |
| `HOLOCRON_LISTEN` | `:9092` | Wire-protocol bind address. |
| `HOLOCRON_TLS_CERT` / `HOLOCRON_TLS_KEY` | — | Enable TLS on the wire listener. |
| `HOLOCRON_AUTH_ISSUER_KEY` | — | PEM Ed25519 public key — enables local-issuer JWT auth. |
| `HOLOCRON_AUTH_JWKS_URL` | — | JWKS endpoint URL — enables RS256 JWT auth against an external OIDC issuer (mutually exclusive with `HOLOCRON_AUTH_ISSUER_KEY`). See [auth.md](docs/auth.md#external-oidc-issuers-jwks-mode). |
| `HOLOCRON_AUTH_EXPECTED_ISSUER` / `HOLOCRON_AUTH_EXPECTED_AUDIENCE` | — | Required `iss` / `aud` claims when `HOLOCRON_AUTH_JWKS_URL` is set. |

Cluster mode, Raft TLS, retention, and the full configuration surface are documented in the [**Operator guide**](docs/operator-guide.md). For TLS specifically, see [**TLS**](docs/tls.md).

## Development

```bash
make build          # compile broker, sdk, cli into ./bin
make test           # run unit tests across all modules
make lint           # gofmt + go vet + staticcheck
make tidy           # go mod tidy in each module
```

Run the full suite with the race detector before merging:

```bash
go test -race ./broker/... ./sdk/... ./proto/... ./examples/... ./cli/...
```

### Container stack

`docker compose` brings up the broker together with the
[holocron-ui](https://github.com/jedi-knights/holocron-ui) dashboard, so you
can watch topics, partitions, messages, connections and consumer-group lag
while you work. Pick a profile — no profile starts nothing:

```bash
docker compose --profile single up --build     # broker on :9092 + dashboard on :3000
docker compose --profile registry up --build   # the above + schema registry on :8081
docker compose --profile cluster up --build    # 3-node Raft cluster + dashboard
```

Then open <http://localhost:3000> for the dashboard, or read the same data raw
at <http://localhost:9094/api/v1/overview>. Producers and consumers run from the
host against the published wire port exactly as before — `go run
./examples/producer` — and appear in the dashboard's Clients view as they
connect.

The dashboard is built from its own repository. To build it from a sibling
checkout instead, and to point it at a specific cluster node:

```bash
HOLOCRON_UI_CONTEXT=../holocron-ui docker compose --profile single up --build
HOLOCRON_UI_TARGET=n1 docker compose --profile cluster up --build
```

The compose stack enables the inspection API with
`--admin-allow-anonymous`, which serves message payloads to anyone who can
reach the port. It is scoped to local development; do not carry that flag into
a deployment reachable from outside a private network.

## Documentation

Background, design, integration, and operations docs all live in [`docs/`](docs/):

- [**What is event-driven architecture?**](docs/eda.md) — start here if logs and brokers are new
- [**Comparison vs alternatives**](docs/comparison.md) — Holocron vs Kafka, JetStream, Redpanda, Pulsar, WarpStream
- [**Integrating in Go**](docs/integration-go.md) — full producer / consumer / streams tutorial
- [**Integrating from non-Go projects**](docs/integration-other-languages.md) — current state and roadmap
- [**Operator guide**](docs/operator-guide.md) — running the broker
- [**TLS**](docs/tls.md) — full TLS surface (server + mTLS + cluster)
- [**Mirror streams**](docs/mirror.md) — cross-cluster replication (pull + push)
- [**Architecture**](docs/architecture.md) — module boundaries and design rules
- [**Data model**](docs/data-model.md) — records, segments, indexes, retention
- [**Roadmap**](docs/roadmap.md) — what's coming next

Topic-specific design notes live in [`docs/stage-6.md`](docs/stage-6.md) (Connect framework), [`docs/stage-8.md`](docs/stage-8.md) (streams DSL), [`docs/stage-9.md`](docs/stage-9.md) (fresh-follower record catch-up), and [`docs/sustaining.md`](docs/sustaining.md) (the post-foundation polish era).

## Contributing

Issues and pull requests are welcome. Please read [`CONTRIBUTING.md`](CONTRIBUTING.md) before opening a PR. The short version:

- One PR, one concern. Conventional Commits for the title and body.
- Add tests with the change. Integration tests for storage and broker; unit tests everywhere else.
- Update `docs/` when behaviour changes. Stale documentation is worse than missing documentation.

## License

[MIT](LICENSE).
