# Integrating Holocron from non-Go projects

**Today:** Holocron has a Go SDK in-tree and hand-written Python, TypeScript, and .NET SDKs in sibling repos, all speaking the stable v1 wire protocol. MQTT 5.0 clients (Paho, mosquitto's clients, HiveMQ MQTT Client, any Section-4.7.2-compliant library) also work today via the MQTT wire adapter — see the [MQTT bullet in README](../README.md#features) and [`multimodel/roadmap.md`](multimodel/roadmap.md#milestone-4--mqtt-50-wire-adapter). Java and Rust clients are not shipped yet.

If you are evaluating Holocron for a non-Go project, this is the page to read.

## What's shipped

- **Go SDK** — in-tree at `sdk/`. Primary reference implementation.
- **Python SDK** — sibling repo [`holocron-python`](https://github.com/jedi-knights/holocron-python). Hand-written against the stable v1 wire protocol. Produces and consumes with the same semantics as the Go SDK.
- **TypeScript SDK** — sibling repo [`holocron-typescript`](https://github.com/jedi-knights/holocron-typescript). Hand-written against the stable v1 wire protocol. Covers edge and full-stack apps.
- **.NET SDK** — sibling repo [`holocron-dotnet`](https://github.com/jedi-knights/holocron-dotnet). Hand-written against the stable v1 wire protocol.
- **MQTT 5.0 adapter** — any compliant client library talks to Holocron over TCP/TLS without translation. Covers QoS 0/1/2, retained messages, shared subscriptions, Will messages (with delay), topic alias, property pass-through, and `$SYS/broker/*` observability per Section 4.7.2.

## What's coming

See [`roadmap.md`](roadmap.md) for the full set of waves. Additional language SDKs (Java, Rust, Ruby, etc.) are demand-driven and not currently scheduled — the [`sdk-strategy.md`](sdk-strategy.md) proposal recommends a Rust client core with per-language bindings (the `librdkafka` model) so parity scales without N hand-written clients, but the Python / TypeScript / .NET SDKs have shipped hand-written against the wire v1 contract.

## Today's options for not-yet-shipped languages

If you need to integrate Holocron now from a service in a language other than Go, Python, TypeScript, .NET, or MQTT-speaking (via Paho / mosquitto / HiveMQ / etc.), you have three paths:

### 1. Wait for the SDK

If you can defer adoption, that's the lowest-friction path. The [Roadmap](roadmap.md) tracks SDK sequencing.

### 2. Use a sidecar

Run a small Go or Python process alongside your service that uses the shipped SDK and exposes a thin HTTP/gRPC façade your service consumes. This works today but pushes operational complexity onto you (a second process per pod, your own protocol design, error handling, retries).

### 3. Roll your own client against the wire protocol

Holocron's wire v1 protocol is documented and conformance-gated — see [`wire-v1.md`](wire-v1.md), [`wire-v1-conformance.md`](wire-v1-conformance.md), and [`wire-v1-examples.md`](wire-v1-examples.md). The reference clients are [`sdk/`](https://github.com/jedi-knights/holocron/tree/main/sdk) (Go, in-tree), [`holocron-python`](https://github.com/jedi-knights/holocron-python) (Python), [`holocron-typescript`](https://github.com/jedi-knights/holocron-typescript) (TypeScript), and [`holocron-dotnet`](https://github.com/jedi-knights/holocron-dotnet) (.NET). The canonical server-side decoder lives at [`broker/internal/server/`](https://github.com/jedi-knights/holocron/tree/main/broker/internal/server).

If you build a custom client and want to upstream it once stable, open an issue first.

## When the SDKs land

This page will be updated with installation and usage guides for each SDK as it ships. Watch the repository or the [Roadmap](roadmap.md) for status.
