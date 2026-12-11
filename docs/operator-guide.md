# Operator guide

This guide is for whoever runs the Holocron broker — either as a daemon on a server or as part of a Kubernetes deployment. For application developers integrating against a running broker, see [`integration-go.md`](integration-go.md).

## Build

```bash
git clone https://github.com/jedi-knights/holocron.git
cd holocron
make build
```

This produces:
- `bin/holocrond` — the broker daemon
- `bin/holocronctl` — the operator CLI

Requirements: Go 1.23 or newer.

## Run a single broker

```bash
# In-memory (data lost on shutdown — fine for testing)
./bin/holocrond --memory --listen 127.0.0.1:9092

# Disk-backed (the production shape)
./bin/holocrond --data-dir /var/lib/holocron --listen 0.0.0.0:9092
```

The startup banner reports the deployment shape, the bind address, and whether TLS is on:

```
holocrond — stage 5 (cluster)
backend: disk at /var/lib/holocron
listening on 0.0.0.0:9092 (wire v1, plain)
press Ctrl-C to exit
```

## Configuration

Every flag has a `HOLOCRON_*` environment-variable fallback. Flags win when both are set.

### Core

| Flag | Env | Default | Purpose |
|---|---|---|---|
| `--data-dir` | `HOLOCRON_DATA_DIR` | `/var/lib/holocron` | Directory for the segmented log + Raft state. |
| `--listen` | `HOLOCRON_LISTEN` | `:9092` | TCP address the wire listener binds to. Empty disables the listener. |
| `--memory` | — | `false` | In-memory store (testing only — data is lost on restart). |
| `--metrics-listen` | `HOLOCRON_METRICS_LISTEN` | — | TCP address to serve Prometheus `/metrics` on. Empty disables; see [Observability](#observability). |
| `--admin-listen` | `HOLOCRON_ADMIN_LISTEN` | — | TCP address to serve the read-only JSON inspection API on. Empty disables; see [Inspection API](#inspection-api). |

### Retention

| Flag | Default | Purpose |
|---|---|---|
| `--retention` | `0` (off) | Delete sealed segments older than this duration. |
| `--retention-bytes` | `0` (off) | Delete oldest sealed segments while a partition exceeds this byte size. |

Both can be set; both run on the same sweeper interval.

### Cluster mode

Multi-node deployments use Raft for leader election and replication.

| Flag | Env | Default | Purpose |
|---|---|---|---|
| `--cluster` | — | `false` | Enable Raft-replicated cluster mode. |
| `--node-id` | `HOLOCRON_NODE_ID` | — | Unique identifier for this node. Required in cluster mode. |
| `--raft-listen` | `HOLOCRON_RAFT_LISTEN` | `:9192` | Raft RPC bind address. |
| `--peers` | `HOLOCRON_PEERS` | — | Cluster membership: `id=raft-addr=wire-addr,...` |
| `--bootstrap` | — | `false` | Bootstrap as the first node. Set on exactly one node when standing up a new cluster. |

Example three-node startup, run on each host:

```bash
# Node 1 (the bootstrap node)
holocrond --data-dir /var/lib/holocron \
  --listen 0.0.0.0:9092 \
  --cluster --node-id n1 --raft-listen 0.0.0.0:9192 \
  --peers 'n1=10.0.0.1:9192=10.0.0.1:9092,n2=10.0.0.2:9192=10.0.0.2:9092,n3=10.0.0.3:9192=10.0.0.3:9092' \
  --bootstrap

# Nodes 2 and 3 — same --peers, omit --bootstrap, change --node-id
```

SDK clients can dial any node; followers redirect with a `StatusNotLeader` reply that the SDK transparently follows.

### TLS

Both the wire-listener and the Raft transport can be wrapped in TLS. See [`tls.md`](tls.md) for the full surface — there are enough flags and design choices that they live in their own document.

## `holocronctl` — the operator CLI

`holocronctl` is the inspect-and-modify counterpart to the daemon. Every subcommand accepts `--addr` (broker address) and the standard TLS flags.

```bash
# Topic management
holocronctl topic list --addr broker:9092
holocronctl topic create --topic events --partitions 4 --addr broker:9092
holocronctl topic describe --topic events --addr broker:9092
holocronctl topic stats --topic events --addr broker:9092 --json

# Records (read-only)
holocronctl tail --topic events --partition 0 --addr broker:9092
holocronctl consume --topic events --group ops --addr broker:9092
holocronctl record fetch --topic events --partition 0 --offset 42 --addr broker:9092

# Consumer groups
holocronctl group list --addr broker:9092
holocronctl group describe --group billing-svc --addr broker:9092
holocronctl offset commit --group billing-svc --topic events --partition 0 --offset 100 --addr broker:9092

# Cluster
holocronctl cluster status --addr broker:9092
holocronctl cluster members --addr broker:9092
holocronctl cluster join --peer-id n4 --peer-addr 10.0.0.4:9192 --addr broker:9092

# Liveness probe (cheap)
holocronctl ping --addr broker:9092 --json
```

Run `holocronctl <command> -h` for command-specific options. Every read-side command supports `--json` for scripting.

## Storage layout

Disk-backed brokers organise data under `--data-dir` like this:

```
/var/lib/holocron/
├── topics.json                 # topic registry (atomic-write rotated)
├── orders.placed/              # one directory per topic
│   ├── 0/                      # one subdirectory per partition
│   │   ├── 00000000000000000000.log     # segment data
│   │   └── 00000000000000000000.idx     # sparse offset index
│   └── 1/
│       └── ...
└── raft/                       # only present in --cluster mode
    ├── raft-log.db
    ├── raft-stable.db
    └── snapshots/
```

For the full data-model reference (segment rollover, sparse-index format, retention semantics, compaction), see [`data-model.md`](data-model.md).

## Container deployment

The repository ships a `docker-compose.yml` with three profiles:

```bash
docker compose --profile single up      # single broker on :9092
docker compose --profile registry up    # broker + schema registry on :8081
docker compose --profile cluster up     # 3-node Raft cluster on :9091/:9092/:9093
```

These are reference deployments — production users are expected to write their own manifests against the published image.

### Fly.io (single-node, private app)

The repo's root `fly.toml` deploys one broker as a private Fly app in region `iad`, joined to the rest of the identity-platform stack over 6PN. It targets the `holocrond` stage of the shared Dockerfile and mounts one Fly Volume at `/var/lib/holocron` for durable segment storage.

One-time setup:

```bash
fly apps create jk-holocron
fly volumes create holocron_data --region iad --size 1 -a jk-holocron
fly deploy
```

The config enables JWT auth against [identity-platform-go](https://github.com/jedi-knights/identity-platform-go)'s `jk-auth-server` JWKS endpoint over 6PN. Three env vars drive the verifier:

- `HOLOCRON_AUTH_JWKS_URL` → `http://jk-auth-server.internal:8080/.well-known/jwks.json`
- `HOLOCRON_AUTH_EXPECTED_ISSUER` → `identity-platform` (matches `AUTH_JWT_ISSUER` on jk-auth-server)
- `HOLOCRON_AUTH_EXPECTED_AUDIENCE` → `https://jk-holocron.internal` (clients request this via the RFC 8707 `resource` parameter on `/oauth/token` — see [ADR-0030](https://github.com/jedi-knights/identity-platform-go/blob/main/docs/adr/0030-resource-indicators-rfc-8707.md) and [`scripts/register-oauth-client.sh`](https://github.com/jedi-knights/identity-platform-go/blob/main/scripts/register-oauth-client.sh) in that repo)

Phase 1 limits, each called out inline in `fly.toml`:

- **No public listener.** The wire protocol is raw TCP, which Fly's HTTP-only edge handlers cannot front. The `[[services]]` block is left commented; 6PN is the only path in.
- **No wire TLS.** East-west traffic is 6PN-internal; TLS is unnecessary until the listener goes public.
- **Single machine, one volume.** HA is Raft replication across multiple machines each with their own volume — not yet modeled. Machine loss is broker-down until Fly reattaches the volume on a new one.

## Observability

The broker exposes six Prometheus-style counters covering record and byte throughput plus produce / fetch RPC counts:

- `holocron_records_produced_total`
- `holocron_records_fetched_total`
- `holocron_produce_requests_total`
- `holocron_fetch_requests_total`
- `holocron_bytes_produced_total`
- `holocron_bytes_fetched_total`

Two live-state gauges surface the multiplexing shape:

- `holocron_broker_requests_in_flight` — RPC handlers that have been dispatched but have not yet produced a response frame. Pair with `holocron_broker_connections_open` to tell "N clients each with 1 call in flight" from "1 client holding N calls on one TCP conn."
- `holocron_broker_connections_open` — accepted-but-not-yet-closed wire TCP connections.
- `holocron_broker_connections_accepted_total` / `holocron_broker_connections_closed_total` — monotonic lifetime totals behind that gauge. The gauge alone cannot show churn: a broker that accepted and dropped ten thousand connections in a second looks identical to an idle one. `rate(holocron_broker_connections_accepted_total[1m])` is the reconnect-storm signal.
- `holocron_events_subscribers` — subscribers attached to the lifecycle event bus, one per open `/events` SSE stream.
- `holocron_events_dropped_total` — lifecycle events dropped because a subscriber's buffer was full. **The bus is lossy by design, so this is the metric that tells you the stream is lying by omission.** Both series are emitted at zero on a healthy broker, deliberately: a counter that first appears when drops begin gives `rate()` no prior sample to difference against, so an alert written against it fires late or not at all. Alert on `rate(holocron_events_dropped_total[5m]) > 0`.

The daemon exposes the endpoint when `--metrics-listen <addr>` (or `HOLOCRON_METRICS_LISTEN`) is set — `holocrond --metrics-listen :9093` serves Prometheus text format at `GET /metrics`. Embedded brokers reach the same endpoint via `broker.ListenMetrics(addr)` on an `embed.Broker`.

### Live event stream

The same HTTP listener serves `GET /events` — a Server-Sent Events stream of broker lifecycle and activity events. Each event is a JSON payload inside an SSE `data:` line. Kinds:

- `topic.created` — new topic (payload includes `partitions`, `retention_ms`, `segment_bytes`)
- `topic.updated` — retention or segment-size change
- `topic.deleted` — topic removed
- `topic.activity` — per-topic produce/consume rollup emitted every 1 s (default). Payload: `records_produced`, `records_consumed`, `bytes_produced`, `bytes_consumed`, `window_ms`. Topics with zero activity in a window emit nothing.
- `client.activity` — wire-connection churn for the window, on the same 1 s tick. Payload: `clients.{connected,disconnected,open}` plus `window_ms`. `connected` and `disconnected` are deltas for the window; `open` is the level at the end of it, so it is not a running total of the other two. A window with no churn emits nothing.
- `group.rebalanced` — a consumer group's generation advanced: a member joined, a stale member was evicted, or the subscribed topic set grew. Payload: `rebalance.{group,generation,member_count}`.

Every `topic.*` kind carries the owning `account` when the topic has one.
That field is what the inspection API's account-scoped stream filters on —
see [Inspection API](#inspection-api).

`client.activity` and `group.rebalanced` carry **no** account, and are
therefore invisible to an account-scoped subscriber — only an operator
token receives them. For `client.activity` that is deliberate: the counts
aggregate every tenant on the broker, so there is no account they belong
to. For `group.rebalanced` it reflects a real gap rather than a decision —
consumer groups are not account-scoped anywhere in the broker, so there is
no owner to stamp. Showing group rebalances to a tenant requires
group-level tenancy first; until then, stamping nothing is what keeps one
tenant's group names out of another's stream.

`client.activity` is a rollup rather than one event per connection on
purpose. The bus holds a fixed buffer per subscriber and drops on full, so
per-connection events during a reconnect storm would evict every other
kind for every subscriber exactly when an operator most needs to see them.
One event per tick is bounded no matter how violent the churn.

Neither kind carries a `topic`, so a `?topic=` filter excludes both.

On a clustered broker every node emits its own stream when the FSM applies the change, so you can subscribe to any node and see the state move.

```bash
# Human-formatted tail — one aligned line per event, Ctrl-C to stop.
holocronctl watch --url http://broker:9093/events

# Raw JSON lines for scripting.
holocronctl watch --url http://broker:9093/events --json

# Any SSE client works:
curl -N http://broker:9093/events
```

Back-pressure: a slow subscriber drops events rather than stalling the publisher. The 15-second keepalive comment line catches silent drops on idle connections.

#### Filtering the stream

Three query parameters narrow what a stream delivers. Each is
repeatable; values within one parameter are OR'd and the parameters are
AND'd with each other. They work identically on `/events` and on the
inspection API's `/api/v1/events`.

| Parameter | Matches |
|---|---|
| `?topic=` | events whose `topic` is exactly this (no globs, no prefixes) |
| `?kind=` | events of this kind — one of the four kinds listed above |
| `?account=` | events whose owning `account` is exactly this |

```bash
# One topic, deletions only.
curl -N 'http://broker:9093/events?topic=orders&kind=topic.deleted'

# Two topics, every kind.
curl -N 'http://broker:9093/events?topic=orders&topic=shipments'
```

Filtering happens after the event leaves the bus, never inside the
publish path: a per-subscriber predicate evaluated while publishing
would put that work on the broker's hot path. A filtered-out event
still consumed the subscriber's buffer slot, so a narrow filter does
not raise the threshold at which a slow client starts dropping.

A malformed filter is rejected with `400` before the stream opens,
rather than accepted as a filter that matches nothing. An unknown
`?kind=` is the case that motivates this — a typo would otherwise
produce a connection that stays open and never delivers, which looks
exactly like a quiet broker and sends you looking in the wrong place.
The error names the offending value and lists the valid kinds. Also
rejected: an empty value (`?topic=`, ambiguous between "unfiltered" and
"the topic whose name is empty"), more than 32 values for one
parameter, and any single value over 256 bytes.

**This stream is unfiltered, by design.** The metrics listener has no
authentication boundary — there is no caller identity to scope to — and it
already exposes per-topic data through the consumer-lag gauge on
`/metrics`. Filtering here would break `holocronctl watch` without closing
anything. Treat `:9093` as an operator-only port and firewall it
accordingly. For a stream a tenant may safely reach, use the
account-scoped `/api/v1/events` on the inspection API.

### Inspection API

A read-only JSON API over HTTP, served on its own listener, under
`/api/v1`. It answers the questions `/metrics` cannot: which topics
exist and where their watermarks are, what a partition's recent
messages actually contain, which consumer groups are behind and by how
much, and which clients are connected right now.

```bash
holocrond --data-dir /var/lib/holocron \
  --listen 0.0.0.0:9092 \
  --auth-issuer-key /etc/holocron/issuer-key.pem \
  --admin-listen 127.0.0.1:9094
```

Embedded brokers reach the same API via `broker.ListenAdmin(addr, opts...)`
on an `embed.Broker`.

| Flag | Env | Default | Purpose |
|---|---|---|---|
| `--admin-listen` | `HOLOCRON_ADMIN_LISTEN` | — | Bind address. Empty disables. Conventional port `:9094`. |
| `--admin-allow-anonymous` | `HOLOCRON_ADMIN_ALLOW_ANONYMOUS` | `false` | Serve without authentication. Required to acknowledge the risk — see below. |
| `--admin-tls-cert` | `HOLOCRON_ADMIN_TLS_CERT` | — | PEM cert chain. Presence enables TLS. |
| `--admin-tls-key` | `HOLOCRON_ADMIN_TLS_KEY` | — | PEM key matching the cert. |
| `--admin-tls-client-ca` | `HOLOCRON_ADMIN_TLS_CLIENT_CA` | — | CA bundle for client-cert verification (optional mTLS). |
| `--admin-tls-require-client-cert` | `HOLOCRON_ADMIN_TLS_REQUIRE_CLIENT_CERT` | `false` | Reject clients without a verified cert. |
| `--admin-tls-min-version` | `HOLOCRON_ADMIN_TLS_MIN_VERSION` | `1.3` | Minimum TLS version (`1.2` or `1.3`). |
| `--admin-cors-origin` | `HOLOCRON_ADMIN_CORS_ORIGIN` | — | Comma-separated exact origins allowed cross-origin. `*` is rejected. |

**It will not start unauthenticated by accident.** `--admin-listen` with
neither `--auth-issuer-key` nor `--admin-allow-anonymous` is a startup
error, not a warning:

```
holocrond: --admin-listen serves message payloads and will not start
unauthenticated: set --auth-issuer-key to require JWTs on it, or pass
--admin-allow-anonymous to accept that risk explicitly
```

The gate is authentication, not TLS. TLS protects the bearer token in
transit but does nothing to stop an unauthenticated caller from reading
every record, and operators routinely terminate TLS at a proxy — so
requiring a cert here would block a legitimate shape while permitting
the dangerous one.

`--admin-allow-anonymous` also overrides a configured verifier, for the
loopback-dashboard shape where wire auth is on but a local read-only API
is not worth issuing a token for. Bind it to `127.0.0.1` when you do.

| Route | Returns |
|---|---|
| `GET /api/v1/health` | `status`, `node_id`, `is_leader`, `wire_version`, `capabilities` |
| `GET /api/v1/overview` | topic + partition counts, open connections, event-bus health |
| `GET /api/v1/topics` | every visible topic with retention, segment size, compaction |
| `GET /api/v1/topics/{topic}` | the above plus `partition_watermarks` (per-partition high water) |
| `GET /api/v1/topics/{topic}/partitions/{p}/records` | a page of records (`?from=`, `?limit=`) |
| `GET /api/v1/groups` | consumer groups with generation and member count |
| `GET /api/v1/groups/{group}` | member assignments plus committed offsets and lag |
| `GET /api/v1/lag` | one lag sample per (group, topic, partition) |
| `GET /api/v1/clients` | connected wire clients, their identity and request counters |
| `GET /api/v1/events` | live SSE stream, scoped to the caller's account |

**Why a separate port from `/metrics`.** The records route returns
message payloads. Port 9093 is by convention an unauthenticated scrape
endpoint that operators have already firewalled open; serving a
payload-reading surface there would hand every existing deployment an
exfiltration path without any config change on their side. The two
listeners never share a mux.

**Authorization.** With `--auth-issuer-key` set (or `WithAdminAuthVerifier`
on an embedded broker), every request needs
`Authorization: Bearer <jwt>` and is gated on the `admin` scope.
Per-topic routes pass the topic as the authorization resource, so a
token scoped `admin:orders` reaches `orders` and is refused on every
other topic. Issue one with `holocronctl auth issue --scope 'admin:*'` (see
[Authorization](authorization.md) for the full command and the scope grammar).

Under `--admin-allow-anonymous` the API is unauthenticated and every
account is visible — acceptable only on a loopback bind or a closed
network.

**Known gap:** one `admin` scope gates both topology and message
payloads. A separable `read:records` would be better, since payload
access is strictly more sensitive than topology, but it needs a
scope-grammar change and therefore SDK coordination. Scope tokens to
specific topics in the meantime.

**Multi-tenancy.** Topics and clients are filtered by the caller's
account. An operator token (no account claim) sees everything; a tenant
token sees only its own account, and a request for another account's
topic answers `404`, not `403` — the status code must not become a
cross-account existence oracle.

**Paging.** `?limit=` defaults to 50 and clamps to 1000. The effective
value is echoed back in the response so a client can tell its request
was capped. There is no `earliest` offset field: the broker tracks no
low watermark, so infer the retained floor from the offset of the first
record a `from=0` read actually returns.

**Live event stream.** `GET /api/v1/events` serves the same Server-Sent
Events feed as the metrics port, filtered to what the caller may see: an
operator token gets every account, a tenant token gets only its own. The
filter is applied after the event is received from the bus, never inside
the publish path — a per-subscriber predicate evaluated while publishing
would put that work on the broker's hot path.

The [stream filters](#filtering-the-stream) work here too, and compose
with that scope as a conjunction. `?account=` therefore only ever
*narrows*: it is how an operator token watches one tenant, and a tenant
passing another account's name receives nothing rather than that
account's events. A query parameter cannot widen what a token may see.

It is advertised as the `events` capability on `/health`, and the route is
absent when the broker has no event bus, so a client can hide its
live-updates feature rather than retry a route that will never exist.

**The stream is a refresh hint, not a data feed.** The bus drops events
for any subscriber that falls behind, with no sequence numbers and no
`Last-Event-ID` replay — a dropped event is undetectable *by the client*.
Use an event to decide *what to re-read*, never as the source of truth for
state. The broker does count the drops: watch `events_dropped` on
`/overview`, or alert on `rate(holocron_events_dropped_total[5m]) > 0`
from the metrics port.

**Clustered brokers.** `/clients` and `/overview` describe the node you
asked, not the cluster. Target the leader (`b.LeaderAddr()`) or
aggregate deliberately. MQTT and MQTT-WebSocket connections terminate in
a different listener and do not appear in `/clients`.

```bash
curl -fsS -H "Authorization: Bearer $TOKEN" http://broker:9094/api/v1/topics
curl -fsS -H "Authorization: Bearer $TOKEN" \
  'http://broker:9094/api/v1/topics/orders/partitions/0/records?limit=10'
```

A ready-to-import [**Grafana dashboard**](grafana/holocron-overview.json) covers throughput rates, request rates, average records per RPC (batching indicator), and cumulative totals. Import instructions are in [`docs/grafana/README.md`](grafana/README.md).

The SDK's `Producer.Stats()` and `Consumer.Stats()` return point-in-time snapshots of in-flight batches, lag, and per-partition state — see the SDK reference in [`integration-go.md`](integration-go.md).

## Limitations and roadmap

Holocron is **alpha**. The [wire v1 protocol](wire-v1.md) is frozen — fields and byte values do not get recycled, and the four SDKs (Go, [Python](https://github.com/jedi-knights/holocron-python), [TypeScript](https://github.com/jedi-knights/holocron-typescript), [.NET](https://github.com/jedi-knights/holocron-dotnet)) track it. The on-disk segment format and the Go `embed` / `holocronctl` surfaces may still change before v1.0. Remaining gaps on the roadmap:

- Jepsen-grade fault injection + public reports — Wave 5 (thesis-critical, next)
- Published latency/throughput benchmarks vs. NATS JetStream and Redpanda — Wave 5 (next)
- Zero-copy fetch path (sendfile) — Wave 5 (after benchmarks). Multiplexed connections already shipped: wire v11's per-frame `reqID` + the server's pipelined-dispatch + the Go SDK's pending-map demux let one TCP connection carry concurrent in-flight RPCs.
- Per-partition Raft for write-throughput scale-out — Wave 4 (demand-driven: triggered when a user hits the single-leader write ceiling)

Leaf nodes and super-cluster geo-replication are listed as demand-driven, not scheduled — mirror streams cover most of what teams reach for either feature for.

See [`roadmap.md`](roadmap.md) for the full sequence.

## Where to go next

- [TLS configuration](tls.md) — full TLS surface (server + mTLS + cluster)
- [Architecture](architecture.md) — module boundaries and design rules
- [Data model](data-model.md) — records, segments, indexes, retention
- [Roadmap](roadmap.md) — what's coming
