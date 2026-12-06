# Integrating Holocron from non-Go projects

**Today:** Holocron has a Go SDK in-tree and a Python SDK in the sibling [`holocron-python`](https://github.com/jedi-knights/holocron-python) repo. TypeScript, Java, and Rust clients are not shipped yet. MQTT 5.0 clients (Paho, mosquitto's clients, HiveMQ MQTT Client, any Section-4.7.2-compliant library) also work today via the MQTT wire adapter — see the [MQTT bullet in README](../README.md#features) and [`multimodel/roadmap.md`](multimodel/roadmap.md#milestone-4--mqtt-50-wire-adapter).

If you are evaluating Holocron for a non-Go project, this is the page to read.

## What's shipped

- **Go SDK** — in-tree at `sdk/`. Primary reference implementation.
- **Python SDK** — sibling repo [`holocron-python`](https://github.com/jedi-knights/holocron-python). Hand-written against the stable v1 wire protocol. Produces and consumes with the same semantics as the Go SDK.
- **MQTT 5.0 adapter** — any compliant client library talks to Holocron over TCP/TLS without translation. Covers QoS 0/1/2, retained messages, shared subscriptions, Will messages (with delay), topic alias, property pass-through, and `$SYS/broker/*` observability per Section 4.7.2.

## What's coming, in order

This is the public roadmap. See [`roadmap.md`](roadmap.md) for the full set of waves.

1. **TypeScript SDK** — next. For edge and full-stack apps.
2. **Other languages** (Rust, Java, .NET, etc.) — the [`sdk-strategy.md`](sdk-strategy.md) proposal recommends a Rust client core with per-language bindings (the `librdkafka` model) so parity scales without N hand-written clients.

There is no published date for either of these. They are gated on the TypeScript spike validating the chosen generation strategy.

## Today's options for not-yet-shipped languages

If you need to integrate Holocron now from a service in a language other than Go, Python, or MQTT-speaking (via Paho / mosquitto / HiveMQ / etc.), you have three paths:

### 1. Wait for the SDK

If you can defer adoption, that's the lowest-friction path. The [Roadmap](roadmap.md) tracks SDK sequencing.

### 2. Use a sidecar

Run a small Go or Python process alongside your service that uses the shipped SDK and exposes a thin HTTP/gRPC façade your service consumes. This works today but pushes operational complexity onto you (a second process per pod, your own protocol design, error handling, retries).

### 3. Roll your own client against the wire protocol

Holocron's wire v1 protocol is documented and conformance-gated — see [`wire-v1.md`](wire-v1.md), [`wire-v1-conformance.md`](wire-v1-conformance.md), and [`wire-v1-examples.md`](wire-v1-examples.md). The reference clients are [`sdk/`](https://github.com/jedi-knights/holocron/tree/main/sdk) (Go, in-tree) and [`holocron-python`](https://github.com/jedi-knights/holocron-python) (Python). The canonical server-side decoder lives at [`broker/internal/server/`](https://github.com/jedi-knights/holocron/tree/main/broker/internal/server).

If you build a custom client and want to upstream it once stable, open an issue first.

## When the SDKs land

This page will be updated with installation and usage guides for each SDK as it ships. Watch the repository or the [Roadmap](roadmap.md) for status.
