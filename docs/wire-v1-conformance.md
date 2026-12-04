# Wire v1 — SDK conformance guide

This document is for authors of a non-Go Holocron SDK (Python,
TypeScript, Rust, ...). It tells you how to prove your encoder and
decoder speak v1 correctly.

The authoritative byte-level spec is
[`wire-v1.md`](wire-v1.md). This guide is the *test* side.

---

## Ground truth

Two companion files ship with every release:

| File | For humans | For SDK tests |
|---|---|---|
| [`wire-v1-examples.md`](wire-v1-examples.md) | ✅ hex dumps + prose per type | ⚠️ parse manually at your peril |
| [`wire-v1-fixtures.json`](wire-v1-fixtures.json) | — | ✅ **load this** |

Both are generated from the same Go encoders by
[`scripts/wire-capture`](../scripts/wire-capture/main.go). CI fails
any change that drifts them from the encoders, so trust what's
checked in.

## Fixture format

`wire-v1-fixtures.json`:

```json
{
  "stable_api_version": 1,
  "wire_version": 10,
  "entries": [
    {
      "name": "ProduceRequest",
      "about": "Single record append to \"events\", partition 0.",
      "struct": {
        "Topic": "events",
        "Partition": 0,
        "Record": { ... }
      },
      "hex": "000000066576656e74..."
    },
    ...
  ]
}
```

Conventions:

- **`name`** is the Go struct name (see `proto/wire.go`). Keep it
  as a stable identifier in your test code.
- **`struct`** mirrors the Go struct's fields, using Go names as
  keys. Numeric enums (e.g. `AcceptCodec`, `CredentialKind`) are
  integers.
- **Opaque bytes** fields (`Credential`, `Record.Key`, `Record.Value`,
  etc.) appear under a `_b64` suffix with base64-encoded content.
  Binary-safe, trivial to decode in every language.
- **`hex`** is the full encoded body of the request/response (no
  frame header). Lower-case hex, no separators.

## The three checks

For each fixture entry, an SDK test suite SHOULD assert all three:

### 1. Encode-equals

Build the struct from `struct`, call your encoder, assert the output
equals `hex`.

```python
# Pseudo-code (Python)
def test_encode(entry):
    obj = build_proto(entry["name"], entry["struct"])
    got = obj.encode()
    assert got.hex() == entry["hex"], f"encoder mismatch for {entry['name']}"
```

### 2. Decode-equals

Decode `hex` to a struct, assert its fields match `struct`.

```python
def test_decode(entry):
    raw = bytes.fromhex(entry["hex"])
    got = decode_proto(entry["name"], raw)
    assert as_dict(got) == entry["struct"], f"decoder mismatch for {entry['name']}"
```

### 3. Round-trip

Decode `hex`, re-encode, assert bytes are identical. This catches
non-canonical encoders that happen to accept the canonical bytes
but produce different bytes on re-encode.

```python
def test_round_trip(entry):
    raw = bytes.fromhex(entry["hex"])
    got = decode_proto(entry["name"], raw).encode()
    assert got.hex() == entry["hex"], f"round-trip drift for {entry['name']}"
```

The Go side runs check 3 itself at
[`proto/conformance_test.go`](../proto/conformance_test.go) so the
fixture file is proven to be a round-trip fixpoint.

## Trailing-byte tolerance

A v1 decoder MUST ignore bytes past the known fields. Append 16
random bytes to each fixture's `hex`, decode, and assert the result
still equals the original `struct`. This is the extension contract
from `wire-v1.md` §Extension policy.

The Go side runs this check at
[`proto/extensibility_test.go`](../proto/extensibility_test.go).

## Live broker tests

Decoding fixtures covers the bit-level contract. For end-to-end
behavior (handshake → produce → fetch → consumer groups → ...),
spin up a real broker in your test setup:

```
go install github.com/jedi-knights/holocron/broker/cmd/holocrond@latest
holocrond --data-dir /tmp/holocron-sdk-tests --addr 127.0.0.1:9092
```

Then your SDK tests dial `127.0.0.1:9092`. The broker binary is a
first-class release artifact — pinned to a specific version, it's
the reference server your SDK must interoperate with.

## Stability commitment

`wire-v1-fixtures.json` is the versioned contract. We commit to:

- The set of fixture names only grows; existing names never change
  type or disappear.
- Within a fixture, the struct and hex pair stays consistent: if
  either changes, the other changes to match, and the change goes
  through PR review with a note explaining the extension.
- `stable_api_version = 1` stays as long as we're on v1. A future
  v2 would ship a new fixture file alongside (e.g.
  `wire-v2-fixtures.json`) and keep v1 unchanged.

If this guarantee ever breaks in a patch release, that's a bug in
us — please report it.

## Validating your SDK against a holocron release

The release artifacts at
`https://github.com/jedi-knights/holocron/releases/tag/vX.Y.Z` include
`CHANGELOG.md`, `VERSION`, and a brokerd binary per platform. The
`docs/wire-v1-fixtures.json` and `docs/wire-v1.md` files are
accessible at that tag via the GitHub raw URL — pin your SDK tests
to a specific release tag so a broker revision in `main` doesn't
silently cause your tests to fail.
