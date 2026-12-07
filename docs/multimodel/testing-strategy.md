# Testing strategy — multi-model broker

**Status: Accepted 2026-12-06 — applied through M4.** The test pyramid below is the one in use for the shipped queue, pub/sub, and MQTT tiers (Paho MQTT 5.0 conformance gate, mosquitto smoke test, WebSocket smoke test, and wire-fixtures drift all run in CI today). Lives alongside [`architecture.md`](architecture.md) and [`spec-review.md`](spec-review.md).

The goal: a test pyramid that (a) matches the user's TDD practice,
(b) catches the specific defect classes a multi-model broker is
vulnerable to, and (c) reuses existing conformance suites wherever
they exist so we're not writing from scratch what the spec authors
already wrote.

---

## 1. Unit test boundaries — per core abstraction

Driven by the abstractions in [`architecture.md`](architecture.md#core-abstractions-and-invariants).
Each boundary below is a black-box test target per
`rules/black-box-testing.md` — tests go through the public interface,
not against internal state.

| Abstraction | Public surface under test | Example invariant |
|---|---|---|
| `Message` | Immutable value type. Encode/decode round-trip. | `Decode(Encode(m)) == m` for every field. |
| `Topic` (Log) | `CreateTopic`, `Append`, `Read`, `HighWater`. | After `Append(m)` returns offset o, `Read(o, 1)` includes m. |
| `Topic` (Queue) | `CreateQueue`, `Publish`, `Consume`, `Ack`, `Nack`. | After `Publish(m)` + `Consume() → (m, d)` + `Ack(d)`, next `Consume` does not return m. |
| `Topic` (PubSub) | `CreatePubSubTopic`, `Publish`, `Subscribe` (callback). | Published message is delivered to every live matching subscriber. |
| `Partition` | Single-writer invariant. | Concurrent `Append` calls serialize; broker records a stable total order. |
| `Subscription` | Filter match + ordering guarantee. | Subscriber to `a/+/c` gets messages from `a/x/c` and `a/y/c` but not from `a/x/d`. |
| `ConsumerGroup` | Join + rebalance + offset commit. | After rebalance, each partition is owned by exactly one member. |
| `QueueDelivery` | Visibility timeout + redelivery + dead-letter. | `Consume` returns m; no ack within timeout → next `Consume` returns m with `deliveryCount+1`. After N redeliveries, m lands on DLQ. |
| `Session` (PubSub) | Resume semantics. | Disconnect + reconnect within expiry → subscriptions survive, pending QoS 1 inflight redelivered. |
| `Principal` / ACL | Auth resolution + verb check. | Principal with scope `produce:orders.*` can `Publish` to `orders.us` but not `audit.us`. |
| Wire codec | Encode/decode symmetry. | `Decode(Encode(msg))` equals original for every opcode in `wire-v12.md`. |

**Per-model smoke tests** (minimal but mandatory):
- `TestLog_PublishConsume_SingleRecord` — happy path.
- `TestQueue_PublishConsume_AckRedelivery` — happy + timeout path.
- `TestPubSub_PublishFanout_TwoSubscribers` — happy path.

**Shared plane smoke tests**:
- `TestAuth_JWT_HappyPath` and one per SASL mechanism.
- `TestWireCompat_v11_ClientAgainstV12_Broker` — backwards-compat gate.

---

## 2. Property-based tests — delivery and ordering invariants

Use `pgregory.net/rapid` for Go property tests (the ecosystem standard
for Go, deterministic replay, shrinking). Each property is an
assertion over an arbitrary sequence of operations.

### Properties per model

**Log model**:
1. **Ordering**: for any sequence of `Append` calls on the same partition,
   `Read` returns them in append order — no reordering, no gaps, no
   duplicates (barring intentional idempotent-producer retry collapse).
2. **Offset monotonicity**: every `Append` returns a strictly-greater
   offset than the previous. No reused offsets.
3. **Idempotent producer**: for a fixed `(producer-id, sequence)`, N
   retries of the same `Append` produce a single stored record.
4. **Retention**: after retention sweep at time T, no records older than
   `T - retention.ms` remain; no records newer than `T - retention.ms`
   are removed.
5. **Consumer-group rebalance**: after any sequence of `Join`/`Leave`,
   every partition is owned by exactly one member (no gaps, no
   overlaps).

**Queue model**:
6. **No-loss**: for every `Publish(m)` that returns OK, there exists a
   future event that either (a) `Ack` for m, or (b) m appears on the DLQ.
7. **Visibility timeout**: between `Consume → (m, d)` and either `Ack(d)`
   or timeout, no other consumer receives m.
8. **Redelivery bound**: m is not redelivered more than
   `max-delivery-count` times before DLQ.
9. **First-attempt order**: first `Consume` to any consumer preserves
   publish order within each partition.

**PubSub model**:
10. **Fan-out**: every live subscriber matching topic T at publish time
    receives the published message exactly once (QoS 1) or at-most-once
    (QoS 0).
11. **Wildcard match**: a message published to concrete topic `a/b/c`
    is delivered to subscribers with filter `a/b/c`, `a/+/c`, `a/#`,
    `+/b/c`, but NOT to `a/b/d` or `x/b/c`.
12. **Shared-subscription fairness**: with N subscribers in a share group
    and M messages, each subscriber receives between `M/N - 1` and `M/N + 1`
    messages (loose fairness).
13. **Session resume**: on reconnect with the same Client ID within
    `session-expiry`, the subscriber sees any inflight QoS 1 PUBLISHes
    redelivered.

**Cross-model**:
14. **Topic namespace isolation**: a `Log` topic and a `Queue` named
    identically (same account) is rejected at `Create`; names are
    unique across model kinds.
15. **ACL denial**: any `Publish`/`Consume` by a Principal without the
    required scope returns `StatusForbidden` and does not mutate state.

### Test shape

```go
// Illustration — not production code; the user has not approved
// implementation yet.
func TestProperty_Log_OrderingPreserved(t *testing.T) {
    rapid.Check(t, func(t *rapid.T) {
        br := newMemoryBroker(t)
        topic := "t-" + strconv.Itoa(rapid.Int().Draw(t, "seed"))
        _ = br.CreateTopic(ctx, topic, PartitionCount: 1)

        // Draw an arbitrary sequence of Append calls.
        n := rapid.IntRange(1, 1000).Draw(t, "n")
        var expected []proto.Record
        for i := 0; i < n; i++ {
            r := rapid.Custom(genRecord).Draw(t, "rec")
            _, err := br.Append(ctx, topic, 0, r)
            require.NoError(t, err)
            expected = append(expected, r)
        }

        got, err := br.Read(ctx, topic, 0, 0, int32(n))
        require.NoError(t, err)
        require.Equal(t, len(expected), len(got))
        for i := range expected {
            require.Equal(t, expected[i].Value, got[i].Value, "position %d", i)
        }
    })
}
```

---

## 3. Conformance tests per wire protocol

Reuse existing conformance suites rather than rewriting. Each entry
below names the suite + how it's integrated.

| Protocol | Existing suite | Integration shape |
|---|---|---|
| Native wire v12 | None (own protocol). | `docs/wire-v12.md` + `docs/wire-v12-fixtures.json` extending the existing v11 fixtures. Fixture-driven; same shape as current `scripts/wire-capture/`. |
| MQTT 5.0 | **Eclipse Paho conformance tool** (`paho-conformance-tool`). HiveMQ also publishes an open-source MQTT 5.0 interop matrix. | A harness binary that boots `holocrond` in dev mode, runs the Paho conformance tool against it, and asserts 100% of the "Required" tests pass. Documented as an acceptance gate. |
| STOMP 1.2 | **Apollo STOMP conformance tests** (archived) + hand-ported subset from the spec document. | A conformance harness in `conformance/stomp/` that exercises every frame type from the STOMP 1.2 spec. |
| AMQP 0-9-1 (later) | **RabbitMQ Java client's test suite** (Apache 2.0). | Java harness — one of the few places we bring in a non-Go tool. Only if we ship AMQP support. |
| HTTP admin | **Schemathesis** (Python, auto-generates tests from OpenAPI). | OpenAPI spec for the admin surface; Schemathesis runs against a booted broker. |
| CloudEvents | **cloudevents/conformance** official tool. | Runs against the broker's CloudEvents binding adapter if we add one. |

**Conformance gate**: each wire protocol's CI job must report
`passed/total` conformance test count on every PR that touches its
adapter. Regressions block merge.

---

## 4. Crash / durability tests

The defining property of a durable broker: **what's acked is persisted**.

**Test shape**: boot `holocrond` with disk backend, append + ack, then
`kill -9` the process mid-operation, restart, verify.

| Scenario | Expected |
|---|---|
| `kill -9` after `Append` returns OK | Restart sees the record at the returned offset. |
| `kill -9` after `Ack` returns OK (queue) | Restart does not redeliver the acked message. |
| `kill -9` mid-segment write (partial frame) | Restart truncates the partial frame; prior records intact. |
| `kill -9` mid-fsync | No records written past the last completed fsync; no records lost at or before. |
| `kill -9` mid-segment-roll | Restart recovers either the old or the new active segment cleanly. |
| `kill -9` with 1 GB of unflushed data | Recovery completes within $N$ seconds proportional to the unflushed size. Set a target: < 10 s / 1 GB. |
| Disk full during write | Append returns `StatusResourceExhausted`; state is not corrupted; next Append after free space succeeds. |
| Corrupted segment (bit-flipped) | Recovery detects (CRC fail) and surfaces a loud error; broker refuses to start on that partition and emits a repair directive. |

**Harness**: a `test/crash/` package with helpers to launch `holocrond`
as a subprocess, drive operations, SIGKILL at a timing point, restart,
and inspect the recovered state. Deterministic SIGKILL timing is
achieved by injecting synchronisation points (write a sentinel file;
test waits for the file; sends SIGKILL; removes file).

**fsync policies** — each crash test runs under `fsync=each`,
`fsync=batch`, `fsync=never`. Different policies have different
acceptable loss windows; the test parametrises on the policy.

---

## 5. Deterministic simulation / fault injection

Multi-model concurrency is where production bugs hide. Two layers:

### Layer A — deterministic-scheduler simulation

Model the broker's concurrency as explicit goroutines + channels under
a controlled scheduler. Based on the pattern from Antithesis + FoundationDB.

**Scope**: the cluster-coordination path (Raft replication, consumer-group
rebalance, session resume). Not the whole broker — just the paths
where ordering between goroutines determines the outcome.

**Tooling**: `maxwellhealth/go-dtc` or a hand-rolled scheduler. Hand-rolled
is realistic given the scope.

**Properties under deterministic simulation**:
- **Raft linearizability**: with arbitrary network partitions + message
  reorderings, committed records are strictly ordered. (Builds on
  `hashicorp/raft`'s own test suite.)
- **Rebalance convergence**: starting from any valid state + any
  sequence of Join/Leave, convergence within $k$ generations.
- **Session expiry safety**: a session expiring during an in-flight
  reconnect does not duplicate state.

### Layer B — fault injection middleware (dev-tool feature)

The `--inject-faults` middleware described in
[`architecture.md`](architecture.md#developer-tool-features) is also a
test tool. Properties above should continue to hold under:
- Message drops of X% on any wire direction.
- Delays of up to Y seconds.
- Duplicate deliveries of X%.
- Forced redelivery on any queue op.

**Harness**: same `test/fault/` package. Chaos tests run in CI nightly
rather than per-PR — they're slow and probabilistic.

---

## 6. Benchmark targets

Benchmarks define the production/dev-tool contract: "if a change
regresses these, it's a bug." Match the shape of `bench/` + `bench-nats/`
+ `bench-redpanda/` so cross-broker comparisons stay valid.

### Per model, per size

| Bench | Metric | Target (M2 Ultra, loopback) |
|---|---|---|
| `BenchmarkLog_PublishBatch_Network/10KiB` | Throughput | ≥ 5000 MB/s (matches current state post-#102). |
| `BenchmarkLog_PublishBatch_Network/100KiB` | Throughput | ≥ 5000 MB/s. |
| `BenchmarkLog_PublishSync_Network/1KiB` | p50 latency | ≤ 30 µs. |
| `BenchmarkQueue_PublishConsume_Ack_Network/1KiB` | p50 round-trip | ≤ 80 µs. |
| `BenchmarkQueue_PublishConsume_Ack_Network/1KiB` | Throughput at `credit=100` | ≥ 500 MB/s. |
| `BenchmarkPubSub_QoS0_100Subscribers_Network/1KiB` | Delivery p50 per sub | ≤ 50 µs. |
| `BenchmarkPubSub_QoS1_SessionResume_1k_Inflight` | Resume latency | ≤ 500 ms for 1k pending. |

### Cross-broker comparison

Extend `bench-nats/` + `bench-redpanda/` to include:
- Queue benchmarks against **RabbitMQ Streams** (newer) and
  **ActiveMQ Classic** (reference queue).
- PubSub benchmarks against **NATS core** and **Mosquitto** (MQTT).

Report ratios in [`docs/bench/`](../bench/) following the existing
`vs-nats.md` + `vs-redpanda.md` template. Add `vs-rabbitmq.md`,
`vs-nats-core.md`, `vs-mosquitto.md`.

### Allocation discipline

Every new SDK or wire-path function runs under `-benchmem`. Regression
rule: no new bench may land with `allocs/op > current_baseline + 2`
without profile evidence that the allocation is unavoidable. Matches
the ongoing discipline established in the current perf PRs.

---

## 7. TDD workflow — how tests get written

Per the user's TDD practice (also enforced by `rules/tdd.md`):

1. **Red** — write the failing test first, through the public surface.
   Black-box per `rules/black-box-testing.md`.
2. **Green** — minimum implementation to make the test pass.
3. **Refactor** — restructure without new behavior.

**New-abstraction gate**: every new type in [`architecture.md`](architecture.md#core-abstractions-and-invariants)
lands with its unit tests + at least one property test for its
invariant before implementation code.

**Legacy-code gate**: any change to `broker/` or `sdk/` that doesn't
have a prior test gets a characterisation test first (per
`/code refactor` convention).

**Mutation testing** (per `rules/mutation-testing.md`): run `gremlins`
per-package on the top 3 high-value modules (`broker/internal/log`,
`broker/internal/broker`, new `broker/internal/queue`). Survivor
clustering identifies where assertions are weak. Not a CI gate — a
diagnostic ran per-PR on changed modules.

---

## 8. Test matrix — what runs where

| Suite | Trigger | Deadline |
|---|---|---|
| Unit + property (fast subset) | Every PR | < 2 min |
| Conformance (native wire v12) | Every PR | < 1 min |
| Conformance (MQTT 5.0) | Every PR touching MQTT adapter | < 3 min |
| Conformance (STOMP 1.2) | Every PR touching STOMP adapter | < 1 min |
| Crash / durability | Every PR touching `broker/internal/log` or `broker/internal/queue` | < 10 min |
| Cross-broker benchmark | Nightly (dedicated runner) | < 60 min |
| Deterministic simulation | Nightly | < 30 min |
| Fault injection chaos | Nightly | < 30 min |
| Mutation testing (changed packages) | On opt-in `/mutation-test` label | < 15 min |

The current repo's CI (one `Test` job on PR) stays as the "fast subset."
Everything slower runs on nightly or on-demand.

---

## 9. What this strategy explicitly does NOT cover

- **Load testing at cloud scale.** Single-node bench matters more for
  the product thesis (dev-tool + credible production); cloud scale is
  a Milestone-6+ concern.
- **Longevity tests** (24 h soak). Worth adding but not in v1 of the
  strategy.
- **Fuzzing of wire codecs.** Add after wire v12 freezes.
