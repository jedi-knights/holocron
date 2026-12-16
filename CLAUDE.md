# CLAUDE.md

Project-specific rules for working in this repo. Global rules from `~/.claude` apply on top.

## What this project is

Holocron is a **single-binary, Go-native message broker for streams of events** — an append-only, replayable, partitioned log sitting between your services. One binary; no JVM, no ZooKeeper, no external coordinator. The category is distributed logs; the category peers are Apache Kafka, Redpanda, and the JetStream layer of NATS.

Within that category, the **sharp competitive frame is NATS JetStream** — the closest peer on operational shape (Go, single binary, no Kafka wire-protocol), with documented weaknesses Holocron's design directly addresses. The product thesis:

> *NATS JetStream, but with real per-partition ordering you can rely on — still in one Go binary.*

Decisions about scope, abstractions, and trade-offs are judged against that thesis: does this make Holocron a better choice than NATS JetStream for someone choosing a Go-native broker today? Stages 1–8 plus the sustaining era shipped the foundation. From here the roadmap is **capability-driven**, prioritized by competitive gap with NATS JetStream and by what production users actually need (TLS, auth, multi-tenancy, KV/Object store layers, more SDKs). The capability matrix in `README.md` is the contract.

## Architectural rules that override defaults

1. **The broker stays dumb.** No transformation, filtering, content-based routing, or user-supplied code in the broker process. Those live in the SDK or in the Stage-6 Connect tier. If a change proposes "let's just add a small hook in the broker," the answer is no.
2. **`broker/internal/...` is private.** No imports from `sdk`, `examples`, `cli`, or any module other than `broker`. Outside callers go through `broker/embed` (public façade) or `broker/inproc` (Transport adapter).
3. **The SDK does not import the broker.** `sdk` imports only `proto`. Producers and Consumers talk to the `sdk.Transport` interface; concrete transports live in `broker/inproc` (Stage 1+) and `broker/internal/server` (Stage 3+).
4. **Capability-driven growth.** The capability matrix in `README.md` is the contract; new abstractions land with the capability that needs them. Do not introduce types, abstractions, or scaffolding for hypothetical future capabilities. A capability ships when it crosses production-quality thresholds (correct under partition / `-race` clean / documented / tested), not when scaffolding is in place.
5. **Per-partition ordering only.** No global ordering across partitions. Code that assumes cross-partition order is incorrect.
6. **Backwards compatibility is scoped.** Alpha — the wire v1 protocol is frozen (fields and byte values do not get recycled, and all four SDKs track it), so wire-visible changes must be additive-only within v1. The on-disk segment format and the Go `embed` / `holocronctl` surfaces remain unstable until v1.0 and change between stages without compatibility shims. Do not add deprecation aliases or version flags for those surfaces before v1.0.

## Module layout

```
proto/         # shared data types — depended on by everything
sdk/           # public Go client; imports only proto
broker/        # daemon module
  cmd/holocrond/
  embed/       # PUBLIC: in-process broker handle (use this from tests/demos)
  inproc/      # PUBLIC: sdk.Transport over a Broker
  internal/    # PRIVATE — storage, log, topic, broker, server
connect/       # source/sink connector framework + reference connectors
registry/      # standalone schema registry (broker-backed)
streams/       # stream processing library (DSL + runtime)
cli/           # holocronctl
examples/      # demos; imports sdk exactly as a downstream user would
```

## Workspace quirks

- `go.work` stitches the modules. `./...` from the workspace root does **not** expand — use the explicit list (`./broker/... ./sdk/... ./proto/... ./connect/... ./registry/... ./streams/... ./cli/... ./examples/...`) or run `make` targets.
- New constructors use **functional options**. Pattern: `sdk.NewProducer(transport, sdk.WithPartitioner(...))`, `embed.NewDisk(dir, embed.WithRetention(...))`.
- The publish hot path is **per-partition single-writer**. Do not introduce broker-wide locks across partitions.
- **`Store` is a Strategy.** New durability backends are new implementations of `storage.Store`, not new methods on existing ones.

## Testing

- `make test` runs everything; always re-run with race before merging: `go test -race ./broker/... ./sdk/...`.
- **Storage and broker** packages must have integration tests; SDK and helpers get unit tests.
- `broker/embed/embed_test.go` is the public-surface acceptance test — new end-to-end behavior should land a test there too.
- Disk tests use `t.TempDir()`; never write to fixed paths.
- A failing test under `-race` blocks merge even if it passes without race. Don't paper over with retries.
- **Always pass `-count=1` when verifying locally.** CI's Test job runs
  `for m in proto sdk broker cli connect kv object registry streams examples; do (cd $m && go test -race -count=1 ./...); done`.
  Without `-count=1` a cached PASS can hide a real failure — notably when the only
  thing that changed is a *data file* the test reads (`docs/wire-v1-fixtures.json`),
  which is exactly the case where you most need the gate. A local green that CI
  contradicts is almost always a stale cache, not a flake.
- **Adding an entry to `docs/wire-v1-fixtures.json` requires a matching case in
  `roundTripForType` in `proto/conformance_test.go`.** The fixture file and that
  switch are a pair: `TestWireV1_ConformanceFixtures_RoundTripThroughGoEncoders`
  fails with `unknown fixture type <name>` otherwise. Variants of one type share a
  case (`"HandshakeRequest", "HandshakeRequest+ClientID"`), and the pairing is the
  point — it proves an elided optional trailer re-encodes correctly in both the
  present and absent forms. Regenerating the fixtures is not sufficient on its own.

## Running

```bash
make build                                    # bin/holocrond + bin/holocronctl
go run ./examples/inproc                      # Stage 1 demo (in-memory, single process)
./bin/holocrond --data-dir /tmp/holocron-foo  # Stage 2 daemon (disk-backed)
```

## Where things live

| Topic | File |
|---|---|
| Project framing, install, usage | `README.md` |
| Durable architectural rules + taxonomy coverage | `docs/architecture.md` |
| Data model (record, topic, partition, offset, segment, index, retention) | `docs/data-model.md` |
| Choosing an ordering primitive (log partition key vs. queue message group) | `docs/ordering.md` |
| Topic-specific design notes | `docs/stage-6.md` (Connect), `docs/stage-8.md` (Streams DSL), `docs/stage-9.md` (fresh-follower catch-up); earlier foundational stages live only in git history |
| Active backlog | `TODO.md` (gitignored) |

## SDK coordination

Three sibling repos hold hand-written SDKs against the v1 wire protocol:

- [`holocron-python`](https://github.com/jedi-knights/holocron-python)
- [`holocron-typescript`](https://github.com/jedi-knights/holocron-typescript)
- [`holocron-dotnet`](https://github.com/jedi-knights/holocron-dotnet)

A change here that **breaks or extends wire-visible capability** must open a tracking issue in each of the three sibling repos (same PR), naming the specific delta and linking back to the broker PR. The broker leads, SDKs follow — do not block merging on the sibling catch-up, but no sibling drifts silently.

**Triggers:** anything under `proto/`; wire-handler code in `broker/internal/server/`; new opcodes or status codes; new `sdk.*Options` / `embed.*Options` that surface new wire behavior; changes to `docs/wire-v1.md`, `docs/wire-v1-fixtures.json`, or `docs/wire-v1-examples.md`; auth / ACL / account-claim semantics on the wire; consumer-group protocol, rebalance, or heartbeat changes; new opcodes for KV / Object / pubsub / queue / MQTT-bridge surfaces.

**Not triggers:** broker-internal refactors with no wire impact; storage-layer changes; Go-only surfaces (Streams DSL, Connect, `holocronctl` internals); docs unrelated to the wire; tests; dependency bumps; CI.

## Stacked PRs get no CI

`.github/workflows/ci.yml` triggers on `pull_request: branches: [main]`. A PR
based on another **feature branch** therefore runs **zero checks** and reports
"no checks reported" — not a pending run, no run at all. Do not let such a PR be
reviewed on that silence; #272 is precisely the PR where CI caught a failure a
cached local green had hidden.

Two follow-on traps when fixing it:

1. **Retargeting an open PR to `main` does not start CI.** A base change fires
   `pull_request: edited`, which is not in the default activity-type set, so no
   workflow runs. `gh pr close <N> && gh pr reopen <N>` fires `reopened`, which
   is in the set — use that rather than an empty commit, which leaves history
   noise.
2. **Until the parent merges, the retargeted diff contains the parent's commits
   too.** Say so in the PR body and name the commit SHA that holds this PR's own
   change, or reviewers read the wrong diff. Rebasing on `main` after the parent
   lands cleans it up.

## Pre-merge checklist

1. Does this change advance a capability on the roadmap in `README.md`, or close a documented gap vs. NATS JetStream?
2. Does it respect the broker-stays-dumb rule?
3. Are no `broker/internal/...` imports introduced from outside the broker module?
4. Does the SDK surface still make sense over a network `Transport` (the default deployment shape since Stage 3)?
5. Do tests pass with `-race`?
6. Behavior change → `docs/` updated in the same PR (per project doc-discipline rule)?
7. Wire-visible change → tracking issues opened in `holocron-python`, `holocron-typescript`, and `holocron-dotnet` (see [SDK coordination](#sdk-coordination))?
