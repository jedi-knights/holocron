# Roadmap

The foundation has shipped. Going forward, work is **capability-driven** — grouped into waves prioritized by competitive gap with NATS JetStream and by what production users actually need. Each capability lands when it crosses production-quality thresholds (correct under partition, `-race` clean, documented, tested), not when scaffolding is in place.

For *why* this is the priority order, see [`comparison.md`](comparison.md).

## Shipped

The eight foundational stages plus the sustaining era are complete. Topic-specific design notes remain for [Connect](stage-6.md), [streams DSL](stage-8.md), and [fresh-follower catch-up](stage-9.md); the polish-era breakdown is in [`sustaining.md`](sustaining.md). Foundational-era rationale (stages 1–5, 7) lives in git history.

- [x] **Stages 1–3 — In-memory pub/sub → persistent segmented log → network wire protocol.** Topics, partitions, fan-out, file-backed segments with sparse index, hand-rolled length-prefixed framing, full opcode coverage for produce / fetch / metadata / commit / create-topic.
- [x] **Stage 4 — Consumer groups and rebalancing.** Range assignment, generation-based heartbeats, broker-durable offsets.
- [x] **Stage 5 — Raft replication and leader election.** `hashicorp/raft`, opt-in `--cluster`, follower redirect on `StatusNotLeader`.
- [x] **Stage 6 — Connect-style framework.** Source/sink connector interfaces, `Worker` runtime, reference file connectors.
- [x] **Stage 7 — Schema registry.** Standalone `holocron-registry` backed by a holocron topic, Confluent-shape HTTP API.
- [x] **Stage 8 — Stream processing library.** Fluent DSL, stateless and stateful operators, `StateStore` interface.
- [x] **Sustaining era.** Per-partition state stores with multi-task parallelism, changelog-backed stores, tumbling/hopping/session windows, stream-stream and stream-table joins, idempotent producer + persistent broker dedup, server-pushed rebalance, full operator-CLI surface, Producer/Consumer observability (`Stats`, `Position`, `Lag`), pipeline-level error handling, DLQ + retry + transform connectors.

## Wave 1 — Production-readiness (shipped)

Without these, no real production user can deploy Holocron. This wave is the gate to the first tagged release — complete as of v0.3.x.

- [x] **Stage 9 — Fresh-follower record catch-up.** `embed.Broker.SyncFromLeader` gates Raft Apply on clustered brokers while the local Store catches up on records produced before the follower joined. See [`stage-9.md`](stage-9.md) for the design and the open follow-up (defensive loud-failure via `AppendAt`).
- [x] **TLS** for client and intra-cluster traffic. Server TLS, optional/required mTLS for clients, mandatory mTLS for Raft. See [`tls.md`](tls.md).
- [x] **Authentication** — JWT credentials from either an operator-held Ed25519 issuer (`holocronctl auth issue` / `inspect`) or an external OIDC authorization server via JWKS (RS256, `kid` rotation, RFC 8707 `resource`-scoped audience), scoped tokens for producers and consumers, denylist with SIGHUP reload (Ed25519 path). See [`auth.md`](auth.md).
- [x] **ACLs** — per-topic publish/subscribe + admin authorization driven by JWT `holocron.scopes` claims. Three verbs (produce/consume/admin), prefix wildcards, deny by default when auth is configured. See [`authorization.md`](authorization.md).
- [x] **Multi-tenancy isolation** — account/namespace-level enforcement on the already-plumbed `holocron.account` claim. Five slices landed: topic visibility (`ListTopics` filtered by account, `Metadata` fail-closed on cross-tenant), topic-name namespacing (tenants must create inside `<account>.*`), per-account produce/fetch quotas (`embed.WithAccountQuotas`), per-account topic + partition caps (`embed.WithAccountLimits`), and per-account on-disk bytes cap at the retention sweeper (`embed.WithAccountRetentionBytes`).
- [x] **Cert hot-reload on `SIGHUP`** — wire TLS cert is re-read from disk on `SIGHUP`; a failed reload keeps the previous cert in place. Client-CA bundle and cluster/Raft TLS do not hot-reload yet (follow-ons). See [`tls.md`](tls.md#cert-rotation).

## Wave 2 — Layered stores (shipped)

NATS JetStream's KV and Object store are heavily used in practice; closing this gap removes the most common reason a team picks JetStream over a Kafka-shaped log.

- [x] **KV store** built on a compacted holocron topic, with the same get/put/watch shape JetStream users expect. Full Get/Put/Delete/Refresh/Watch surface over any `sdk.Transport` — in-process via `broker.Transport()` or over the network via `sdk/net.Dial`. Remaining follow-ups: multi-partition routing, Watch overrun signaling, and initial-state replay on Watch (JetStream's "values then DELIMITER" shape).
- [x] **Object store** for large blobs, chunked across log records. Put/Get/Delete/Watch over any `sdk.Transport`, in-process or over the network. Chunks default to 128 KiB (tunable per Put); materialization indexes metadata + chunk offsets without buffering chunk bodies; Get streams via `sdk.Transport.Fetch`; Watch emits exactly one Update per object write (never per chunk). Remaining follow-ups: `List`, Info-only read, chunk GC for deleted objects, digest verification, resumable Put/Get, multi-partition routing.

## Wave 3 — Ecosystem reach (shipped)

- [x] **Stable, documented v1 wire protocol** — the contract for non-Go clients. Length-prefixed binary framing, full opcode coverage, versioned handshake, fixture-driven conformance suite ([`wire-v1-conformance.md`](wire-v1-conformance.md)).
- [x] **Python SDK** — lives in the sibling [`holocron-python`](https://github.com/jedi-knights/holocron-python) repo; speaks the same wire v1 protocol as the Go SDK.
- [x] **TypeScript SDK** — lives in the sibling [`holocron-typescript`](https://github.com/jedi-knights/holocron-typescript) repo; speaks the same wire v1 protocol as the Go SDK. Covers edge and full-stack apps.
- [x] **.NET SDK** — lives in the sibling [`holocron-dotnet`](https://github.com/jedi-knights/holocron-dotnet) repo; speaks the same wire v1 protocol as the Go SDK.
- [x] **MQTT 5.0 wire adapter** — compliant client libraries (Paho, mosquitto's clients) connect without translation. QoS 0/1/2, retained messages, shared subscriptions, session takeover, Will messages (with delay), topic alias, property pass-through, Section 4.7.2 `$SYS/broker/*` observability, WebSocket listener, CONNECT `UserName`/`Password` auth, Paho conformance gate in CI. Tracked slice-by-slice in [`multimodel/roadmap.md`](multimodel/roadmap.md#milestone-4--mqtt-50-wire-adapter).

## Wave 4 — Distribution and edge

- [x] **Mirror / source streams** for cross-cluster replication. Pull + push connectors shipped as a `connect` pair, `holocronctl mirror start|push|status` CLI, TLS + JWT end-to-end, per-task sink publish-progress + Source per-partition `Lag()` metrics. See [`mirror.md`](mirror.md).
- [ ] **Per-partition Raft** (currently per-cluster) for write-throughput scale-out. *Trigger: a real user hits the single-leader write ceiling.* All partitions today share one Raft group, which caps cluster-wide write throughput at single-leader throughput; splitting Raft per partition is the correct answer long-term, but no current user is throttled.

## Wave 5 — Hardening (post-M4)

Ordered by thesis weight, not calendar. The first three are what a credible alpha → beta → v1.0 promotion needs; the rest follow. "Post-M4" means these pick up now that the multi-model expansion through Milestone 4 has shipped — see [`multimodel/roadmap.md`](multimodel/roadmap.md).

- [x] **Jepsen-grade fault injection** with public, reproducible reports — thesis-critical. The competitive line against JetStream is *real per-partition ordering*, and Holocron now has its own evidence rather than comparison to JetStream 2.12.1's result. Seven nemeses shipped as in-tree Go tests under `make jepsen`: leader crash, follower crash, minority partition (reversible, asymmetric proxy), repeated/oscillating partition, majority partition (true bidirectional via injectable `raft.StreamLayer`), rolling follower restart (disk-backed, state survives close/reopen), and disk fault (fault-injecting storage wrapper with cluster stall-tolerance check). Clock skew is parked — hashicorp/raft has no clock-injection seam, so testing it in-tree would need an upstream change. Full suite runs in ~30 s under `-race`. See [`docs/jepsen/`](jepsen/) for per-nemesis invariants, harness details, and the FSM storage-error gap — step 1 of repair (operator-visible counter + alert) shipped in #218; automatic repair for divergent followers remains follow-on.
- [ ] **Published latency and throughput benchmarks** vs. NATS JetStream and Redpanda on controlled hardware, refreshed per release. The [`bench/`](bench) harness, comparative-broker setup, and reference snapshots already exist ([`vs-nats.md`](bench/vs-nats.md), [`vs-redpanda.md`](bench/vs-redpanda.md)); the publication pipeline shipped too — `scripts/publish-bench.sh` + `make publish-bench` write a dated, hardware-tagged report to [`bench/reports/`](bench/reports/) and the canonical hardware spec is at [`bench/HARDWARE.md`](bench/HARDWARE.md). What's left is a canonical-baseline run on hardware matching the spec.
- [x] **Built-in Grafana dashboard and Prometheus alerting rules** for the daemon's metrics surface. Twelve panels over the throughput/RPC counters exposed at `/metrics`, plus the full alert surface: reachability (`HolocronBrokerDown`, `HolocronBrokerAbsent`), per-reason error rate (`HolocronProduceErrorRate`, `HolocronFetchErrorRate`), consumer lag (`HolocronConsumerLagExceedsThreshold`), p95 latency (`HolocronProduceP95LatencyHigh`, `HolocronFetchP95LatencyHigh`), and FSM divergence (`HolocronFSMApplyErrors`). The underlying metric surface widened past the initial six counters to include per-reason error counters, a consumer-lag gauge, per-RPC duration histograms, and a labeled FSM-apply-error counter. See [`docs/grafana/`](grafana/).
- [ ] **Sendfile / zero-copy on the fetch path** and other deferred performance items from the sustaining-era backlog ([`sustaining.md`](sustaining.md#deferred-work)). Optimization, not differentiator — scheduled after benchmarks publish so the delta is measurable. Multiplexed connections are no longer on this bullet: wire v11 + the server's pipelined-dispatch + the Go SDK's pending-map demux shipped during the sustaining era.

## Demand-driven (not scheduled)

Items on the NATS JetStream feature list that are not on the committed roadmap. Mirror streams already cover the overwhelming majority of what teams reach for these for; revisit any entry when a real user asks.

- **Leaf nodes** for edge / IoT gateway connectivity. Mirror streams handle most "forward from edge to central" cases; a leaf-node implementation would add lazy forwarding + selective subject interest at substantial design cost.
- **Super-cluster-style geo-replication.** Gateway nodes + cross-cluster interest propagation + loop detection. Mirror streams cover most geo-replication needs today.
