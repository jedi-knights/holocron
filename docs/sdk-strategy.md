# Multi-language SDK strategy

> **Status: proposal, not adopted.** Since this document was first written,
> three hand-written non-Go SDKs have shipped against wire v1 — Python
> ([`holocron-python`](https://github.com/jedi-knights/holocron-python)),
> TypeScript ([`holocron-typescript`](https://github.com/jedi-knights/holocron-typescript)),
> and .NET ([`holocron-dotnet`](https://github.com/jedi-knights/holocron-dotnet)).
> The hand-written path is the one Wave 3 took. This document is kept
> because the *language independence* and *no performance regression*
> requirements it names are still the right requirements to apply to any
> future SDK (Java, Rust, Ruby). It recommends a Rust client core with
> thin per-language bindings (the `librdkafka` model) as the only path
> that satisfies both as the SDK count grows. Revisit this proposal if
> feature drift between the four current SDKs becomes a real pain, or
> before committing to a fifth and sixth hand-written client.

## The question

Holocron ships a Go SDK in-tree and hand-written Python, TypeScript, and
.NET SDKs in sibling repos
([`holocron-python`](https://github.com/jedi-knights/holocron-python),
[`holocron-typescript`](https://github.com/jedi-knights/holocron-typescript),
[`holocron-dotnet`](https://github.com/jedi-knights/holocron-dotnet)).
Deciding how to close the remaining language gap — Java, Rust, Ruby, and
whatever comes next — is what this document scopes. Two requirements are
non-negotiable and scope the choice for how additional SDKs should be built:

1. **Language independence.** Holocron exists to provide event-driven
   architecture capabilities across heterogeneous services. Any strategy
   where non-Go clients lag the Go SDK on features or correctness fails the
   requirement, because production EDA users mix languages and need every
   service on the same contract at the same time.
2. **No performance regression.** The Go SDK is the perf reference. A
   Python or Java service producing or consuming through Holocron must
   reach the same throughput and latency floor as a Go service on
   equivalent hardware. Strategies that impose a structural perf ceiling
   — bytes through user space when zero-copy was possible, HTTP/2 framing
   overhead, no `sendfile` on the fetch path — fail the requirement.

**Scope.** Server-side languages only (Python, Node.js, Java, .NET, Rust,
Ruby, Go). Edge runtimes (Cloudflare Workers, Deno Deploy, browser, WASM)
are explicitly out of scope and do not constrain the choice.

Additional context that shapes the trade-offs:

- **Small team, pre-alpha.** Every SDK is a long-tail maintenance
  commitment; the budget cannot support N hand-written clients at parity.
- **"One Go binary, no native deps" is part of the thesis — for the
  *broker*.** The broker stays pure Go. The client side has more freedom.
- **Wire is already protobuf payloads** inside a hand-rolled length-prefixed
  TCP frame. The IDL is half-done.
- **Per-partition ordering is the differentiator vs NATS JetStream.** Every
  client must preserve the correctness guarantees, not just the Go one.

Three options are on the table.

## Option A — Per-language native SDKs

One hand-written, idiomatic client per language. This is what the current
roadmap describes.

**Status: disqualified by language independence.**

Hand-written SDKs drift in features and ship cadence by construction. The
Go SDK getting consumer groups in March and the Python SDK getting them in
September is not language-independent — it is Go-favoured with a long
tail. Kafka's pre-`librdkafka` history is the cautionary tale; that's
precisely the problem `librdkafka` was created to solve. A small team
cannot maintain N hand-written clients at feature and behavioural parity.

This option survives only as an optional ergonomic polish layer on top of
one of the others, where it may not add features ahead of the canonical
implementation.

## Option B — gRPC wire, generated clients

Replace the hand-rolled wire with gRPC. Payloads are already protobuf, so
this is mostly a framing and service-definition change. Every language
`protoc` supports gets a generated client.

**Status: disqualified by no-performance-regression.**

gRPC pays a real, structural cost on the fetch hot path:

- **No `sendfile` / zero-copy.** gRPC wraps every message in HTTP/2 framing
  plus a 5-byte gRPC envelope. Every byte must traverse user space. The
  deferred zero-copy fetch item in Wave 5 of the roadmap is structurally
  incompatible with a gRPC wire — the optimisation Kafka uses to push close
  to NIC line rate on the fetch path is unavailable.
- **More CPU per message.** HTTP/2 parsing, HPACK header decoding, and the
  gRPC envelope cost meaningfully more CPU than the current length-
  prefixed framing on a fetch-saturated workload.
- **Latency tail.** HTTP/2 flow control and head-of-line dynamics add
  measurable jitter at p99 on streaming consumers.

The delta on typical event-volume EDA workloads is small enough to be
acceptable in many shops, but the requirement is "no performance
regression," and the loss on the fetch path is fundamental, not a matter of
tuning. gRPC cannot match the perf ceiling the Go SDK already enjoys.

Documented here because future readers will ask "why didn't we just use
gRPC?" — the answer is the fetch path, not anything subtler.

## Option C — Rust client core with FFI bindings (`librdkafka` model)

One Rust implementation of the client — call it `libholocron` — exposing a
stable C ABI. Per-language clients are thin shims that call into it:
`pyo3` + `maturin` for Python, `napi-rs` for Node.js, JNI for Java,
P/Invoke for .NET, native `cargo` for Rust. All bindings inherit identical
wire-protocol behaviour and identical perf characteristics by construction.

This is the model Confluent settled on for Kafka after per-language SDKs
proved unmaintainable, and the only model in the field that has
demonstrably delivered both language independence and perf parity.

**Pros.**

- **Both hard requirements met.** Single implementation means no
  behavioural or feature drift across languages. Rust performance means no
  perf regression relative to the Go SDK — the core can use the same
  hand-rolled wire, the same `sendfile` fetch path (Wave 5), the same
  careful buffer management.
- **Wire protocol stays hand-rolled binary.** No gRPC migration; the
  existing framing and the Wave 5 zero-copy fetch work remain on the table.
- **Broker stays pure Go.** The "one binary, no native deps" property on
  the broker side is untouched. Only the *client* side picks up a native
  dependency.
- **N languages supported by one team.** Adding Ruby is a small binding
  crate, not a from-scratch SDK.

**Cons.**

- **Client-side native dependency.** Users install a prebuilt wheel /
  native module / shared library, not pure source. This is a real
  ergonomic cost and an install-path failure mode that pure-source SDKs
  don't have.
- **Packaging matrix.** Prebuilt binaries per OS × arch × runtime version.
  Linux x86_64/aarch64, macOS x86_64/aarch64, Windows x86_64 across Python
  (every supported version), Node.js (every supported version), Java
  (one), .NET (one). Well-understood CI patterns exist (`cibuildwheel`,
  `napi-rs prebuild`, `jib`) but it is ongoing work and a real bus-factor
  surface.
- **FFI debugging is harder than pure-language stacks.** Stack traces stop
  at the boundary; memory bugs in the core surface as host-language
  crashes rather than catchable exceptions.
- **Edge runtimes are excluded.** Out of scope per the requirements above,
  noted here so the exclusion is explicit rather than accidental.
- **Two implementations of the client logic exist** in the project: the
  Rust core, and the pure-Go SDK (see below). Drift between them is
  bounded only by the shared conformance test suite — a real risk that
  needs the suite to be load-bearing.

## Recommendation

**Adopt Option C.** It is the only path in the field that satisfies both
hard requirements.

Concretely:

1. **Stable, documented v1 wire protocol — hand-rolled binary, unchanged
   in shape.** The Wave 3 prerequisite ships as a versioned spec document
   plus a runnable conformance suite, not a gRPC service. The conformance
   suite is the contract.
2. **Build `libholocron` in Rust.** Single client implementation exposing
   a stable C ABI. Implements the v1 wire, consumer groups (including
   server-pushed rebalance), idempotent producer, observability hooks.
   The same fetch-path optimisations the Go SDK gets in Wave 5 (zero-copy)
   the Rust core gets too.
3. **The Go SDK stays pure Go** as a parallel reference implementation.
   Rationale: the broker is pure Go, so Go users should not pay a cgo tax
   to talk to their own native broker, and the Go SDK's continued
   existence is the forcing function that catches Rust-core regressions
   early. Both implementations are gated by the shared conformance suite —
   any behaviour the spec mandates is verified against both on every
   release.
4. **Publish thin idiomatic bindings** for Python, Node.js, Java, .NET,
   and Ruby as the supported non-Go clients. These are hand-written
   ergonomic wrappers around the Rust core, not generated code, but they
   add zero features ahead of the core. Adding a feature means landing it
   in the wire spec, the Rust core, *and* the Go SDK in the same release.

The reasoning: language independence and perf parity are achievable
together only when one well-tuned implementation backs every language.
That is the structural insight `librdkafka` proved out for Kafka over a
decade. The cost is a client-side native dependency — an explicit trade
against install ergonomics, accepted here because the alternatives fail
one or the other non-negotiable requirement.

## What's reachable, and what stays single-language

The Rust core makes the SDK surface language-independent at perf parity.
For completeness, naming what is and isn't covered:

**Language-independent, perf-parity via `libholocron`:**

- Produce, fetch, metadata, commit, create-topic — the core wire ops.
- Consumer groups, including server-pushed rebalance.
- Idempotent producer with broker-side dedup.
- Observability hooks (`Stats`, `Position`, `Lag`).
- TLS, mTLS, and JWT/NKey authentication once shipped in Wave 1.

**Already language-independent today, no SDK work required:**

- **Schema registry** — Confluent-shape HTTP API; reachable from any
  language that speaks HTTP.
- **`holocronctl`** — operator surface with `--json` everywhere;
  scriptable from any environment.

**Still single-language even with the Rust core:**

- **Streams DSL** — library code, not a wire surface. A Python or Node
  equivalent is a separate, much larger project. Teams in non-Go
  environments compose stateful logic at the application layer using the
  producer/consumer primitives — the same pattern Kafka users adopt
  outside the JVM.
- **Connect framework** — Go interface today. Connectors written in
  other languages would need a Connect-shaped runtime per language, which
  is out of scope for the SDK strategy.

Naming this split up front prevents "language-independent EDA" from being
read as a promise broader than the Rust core can keep.

## Open questions before committing

These need answers before the proposal becomes the roadmap:

- **Rust core ownership.** Holocron is a Go project; adding a Rust
  subproject means either growing the team's language scope or scoping
  the Rust work tightly enough that one or two contributors carry it.
  Which?
- **Go SDK fate.** Keep pure-Go (this proposal's recommendation) or
  migrate Go users onto cgo bindings (Confluent's choice for
  `confluent-kafka-go`)? Pure-Go preserves the Go SDK's current
  ergonomics and acts as a drift detector; the trade-off is maintaining
  two implementations forever.
- **Conformance suite as the contract.** The shared suite needs to be
  authoritative enough that "passes conformance" is a meaningful claim.
  How exhaustively does it cover ordering edge cases, rebalance timing,
  retention boundaries, idempotency replay?
- **Packaging CI ownership.** Who owns the wheel / prebuild publishing
  pipeline, and what's the bus factor on the build matrix?
- **Version skew policy.** Rust core and language bindings may release
  independently. Does the project allow a bindings release to lag the
  core by a release, or must they ship together?

## If this proposal is accepted

The Wave 3 entry in [`roadmap.md`](roadmap.md) is rewritten as:

- **Stable v1 wire protocol** — versioned spec plus conformance suite.
- **`libholocron`** Rust client core implementing the v1 spec.
- **Go SDK** validated against the conformance suite as a parallel
  pure-Go reference implementation.
- **Python, Node.js, Java, .NET, Ruby bindings** published as supported
  clients on top of `libholocron`.

[`integration-other-languages.md`](integration-other-languages.md) is
rewritten to describe the binding-based install path (`pip install
holocron`, `npm install @holocron/client`, and so on) and to be honest
about which surfaces (Streams DSL, Connect framework) stay Go-only.
