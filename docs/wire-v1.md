# Holocron wire protocol — v1

This is the contract between a Holocron broker and any client that
speaks the wire — the in-tree Go SDK in `sdk/net`, the sibling
[holocron-python](https://github.com/jedi-knights/holocron-python),
[holocron-typescript](https://github.com/jedi-knights/holocron-typescript),
and [holocron-dotnet](https://github.com/jedi-knights/holocron-dotnet)
SDKs, and anything else.

> **v1 freezes the shape below.** Later work may add trailing fields
> to any request/response and add new opcodes/status codes from the
> reserved ranges, but no field moves, no byte value is recycled,
> and no existing semantic changes.

Byte-level examples for every type live in
[`wire-v1-examples.md`](wire-v1-examples.md) and can be regenerated
from the authoritative Go encoders with:

```
go run ./scripts/wire-capture > docs/wire-v1-examples.md
```

If an SDK's encoder output disagrees with that file, one side is
wrong. The Go file is the reference.

---

## Transport

TCP, big-endian wire byte order. Clients connect, perform the
handshake (§Handshake), then send framed requests and receive framed
responses on the same connection. One connection is one logical
session.

TLS is optional; when enabled on the broker, the entire bytestream
is wrapped — the wire format inside the TLS tunnel is unchanged.

## Framing

Every request and every response is one frame:

```
+--------+---------------------+--------------+
| opcode |  body length (u32)  |  body bytes  |
|  u8    |   big-endian        |  (0..2^32-1) |
+--------+---------------------+--------------+
```

| Field | Width | Notes |
|---|---|---|
| `opcode` | 1 byte | See §Opcodes. Responses echo the request opcode. |
| `body length` | 4 bytes, big-endian | Byte count of the body that follows. |
| `body` | length bytes | Shape depends on opcode. §Requests / §Responses. |

Clients and brokers MUST reject frames whose declared length exceeds
their configured maximum (default 32 MiB) without consuming the
body.

## Handshake

Immediately after TCP accept, the client sends `OpHandshake` and
waits for the response before any other request. The broker reads
the handshake, validates the version and credential, and replies
with `OpHandshake + status`.

### HandshakeRequest body

```
+---------+---------+----------+----------+----------+-----------+------------------+
| version | kind    | cred len | cred ... | cid len  | client id | (trailing bytes) |
|  u8     |  u8     |  u32     | bytes    | u32, opt | bytes     | ignored for v1   |
+---------+---------+----------+----------+----------+-----------+------------------+
```

- `version` = the client's `WireVersion`. The broker compares
  against its own; on mismatch the handshake reply is
  `StatusVersionMismatch` and the connection closes.
- `kind` = `CredentialKind`:
  - `0x00` — None (anonymous; allowed only when the broker is
    unauthenticated or has `WithAnonymousAllowed`).
  - `0x01` — API key (opaque bytes).
  - `0x02` — JWT (opaque bytes; Ed25519-signed per `auth.md`).
- `cred len`+`cred` = the credential's byte-length prefix and bytes.
- `cid len`+`client id` = **optional**. An advisory label the client
  picks for itself, surfaced on the broker's inspection API so
  operators can tell connections apart.
  - **Omitted entirely when empty.** A client that does not supply one
    sends the pre-clientID byte stream unchanged, which is why the
    `HandshakeRequest` fixture hex is untouched and
    `HandshakeRequest+ClientID` was added beside it rather than
    replacing it. Omitting it is valid forever.
  - **Never an authorization input.** It is client-asserted and
    unverified; the trustworthy identity is the Principal derived from
    `cred`. Brokers must not use it as a map key or a metrics label
    (unbounded cardinality from an attacker-controlled string).
  - **At most `MaxClientIDLen` (128) bytes.** A longer or unparseable
    trailing region decodes as "no client ID" and MUST NOT fail the
    handshake — a future field appended here by a newer SDK has to stay
    compatible with this decoder.

Clients that support only v1 MUST set `version = 10` (the
WireVersion underlying v1) and MUST send a `kind` byte even for
anonymous. Older pre-v10 handshakes with no credential field are
rejected.

### HandshakeResponse body

```
+---------+---------+
| status  | message |
|  u8     | (u16-len string, UTF-8, may be empty) |
+---------+---------+
```

`status = StatusOK` means the handshake is complete. Any other
status means the connection is terminating after this frame.

## Opcodes

v1 freezes the following byte-value mapping. **Never reuse a
retired opcode value**: if an operation is deprecated and removed,
its byte stays reserved forever.

| Byte | Opcode | Description |
|---|---|---|
| `0x01` | `OpProduce` | Append one record to a partition. |
| `0x02` | `OpFetch` | Bounded synchronous read from a partition. |
| `0x03` | `OpMetadata` | Topic metadata (partition count). |
| `0x04` | `OpCreateTopic` | Register a new topic. |
| `0x05` | `OpCommit` | Commit a consumer-group offset. |
| `0x06` | `OpHandshake` | Connection handshake (first frame on a session). |
| `0x07` | `OpJoinGroup` | Join a consumer group, receive partition assignment. |
| `0x08` | `OpHeartbeat` | Report liveness; optional long-poll for rebalance signal. |
| `0x09` | `OpLeaveGroup` | Deregister from a consumer group. |
| `0x0A` | `OpSync` | Request durable persistence of buffered writes. |
| `0x0B` | `OpProduceBatch` | Append many records in one round trip. |
| `0x0C` | `OpHighWater` | Partition high-water offset. |
| `0x0D` | `OpClusterMembers` | Raft cluster membership. |
| `0x0E` | `OpAddVoter` | Add a Raft voter (admin). |
| `0x0F` | `OpRemoveVoter` | Remove a Raft voter (admin). |
| `0x10` | `OpListSegments` | Segment manifest for a partition (snapshot transfer). |
| `0x11` | `OpFetchSegmentChunk` | Byte-range read from a specific segment file. |
| `0x12` | `OpDeleteTopic` | Remove a topic (admin). |
| `0x13` | `OpListTopics` | Enumerate every TopicConfig. |
| `0x14` | `OpListGroups` | Enumerate consumer groups. |
| `0x15` | `OpDescribeGroup` | Per-member partition assignments for one group. |
| `0x16` | `OpClusterStatus` | Leader ID and address (admin). |
| `0x17` | `OpUpdateTopicConfig` | Change retention / segment bytes on an existing topic. |
| `0x18` | `OpListGroupOffsets` | Per-partition committed offsets for one group. |
| `0x19` | `OpDeleteGroup` | Drop a consumer group (admin). |

Wire v12 added the queue and pub/sub tiers (see
[`docs/multimodel/`](multimodel/README.md)). A v11 client that uses
only the log opcodes above keeps working unchanged:

| Byte | Opcode | Description |
|---|---|---|
| `0x1A` | `OpQueueCreate` | Register a queue with its visibility timeout, max delivery count, and DLQ. |
| `0x1B` | `OpQueueConsume` | Take one pending message off a queue. |
| `0x1C` | `OpQueueAck` | Finalise a delivery. |
| `0x1D` | `OpQueueNack` | Return a delivery for redelivery (or DLQ routing at the cap). |
| `0x1E` | `OpQueuePublish` | Append a record to a queue. |
| `0x1F` | `OpPubSubPublish` | Fan a message out to every matching subscriber. |
| `0x20` | `OpPubSubSubscribe` | Register interest in a topic filter. |
| `0x21` | `OpPubSubUnsubscribe` | Cancel a subscription. |
| `0x22` | `OpPubSubTree` | Snapshot of active filters and the drop counter. |
| `0x23` | `OpQueueFlow` | Arm AMQP-style link credit for one (queue, consumer). |
| `0x24` | `OpQueueBind` | Bind a queue to a topic pattern (ADR-0008). |
| `0x25` | `OpQueueUnbind` | Detach a queue binding. |
| `0x26` | `OpQueueBindings` | Enumerate active queue bindings. |

New v1-era opcodes allocate from `0x27` upward. v1 clients that
receive an unknown response opcode MUST close the connection — the
server broke the contract.

## Status codes

The first byte of every response body is a `Status`. v1 freezes:

| Byte | Status |
|---|---|
| `0x00` | `StatusOK` |
| `0x10` | `StatusUnknownTopic` |
| `0x11` | `StatusInvalidPartition` |
| `0x12` | `StatusInvalidRequest` |
| `0x13` | `StatusTopicExists` |
| `0x20` | `StatusVersionMismatch` |
| `0x30` | `StatusUnknownMember` |
| `0x31` | `StatusRebalanceNeeded` |
| `0x40` | `StatusNotLeader` |
| `0x50` | `StatusUnauthorized` |
| `0x51` | `StatusForbidden` |
| `0x60` | `StatusRateLimited` |
| `0xFF` | `StatusInternal` |

New v1-era status codes allocate above `0xA0`. Clients MUST
surface unknown codes as a generic error (don't crash) carrying the
raw byte so the operator can see what the server reported.

## Request / response bodies

The byte layout of every request and response type is defined by the
`Encode`/`Decode` pair in `proto/wire.go`. The canonical byte dump
for a representative value of each type is in
[`wire-v1-examples.md`](wire-v1-examples.md). SDK authors should
implement their decoder/encoder against those examples.

Here, we specify only the **contract rules**, not the layout:

1. **Append-only trailing fields.** A later broker revision may
   append fields to any request or response body. v1 decoders MUST
   read the known prefix and ignore any trailing bytes. v1 encoders
   MUST NOT append fields unknown to v1 — those are reserved for
   later revisions.
2. **No field reorders, no renames, no semantic changes.** Within
   v1, no byte moves. If a field's meaning changes, it needs a new
   opcode.
3. **Length-prefixed byte strings.** All opaque-bytes fields
   (`Credential`, `Record.Key`, `Record.Value`, header values, etc.)
   use a `u32` big-endian length followed by that many bytes.
4. **UTF-8 strings** use the same `u32`-length-prefix shape. The
   broker does not validate UTF-8; non-UTF-8 bytes round-trip.
5. **Integers** are big-endian, fixed-width.
6. **Records** carry `Headers`: a `u32` count followed by `(key_str,
   value_bytes)` pairs. Headers are opaque to the broker.
7. **Elided optional trailers are not positional.** Some optional
   trailing fields are omitted from the encoding entirely when they
   hold their zero value, so the common case stays byte-identical to
   a frame from a client that predates the field. The known cases are
   `HandshakeRequest.ClientID` (omitted when empty) and
   `QueuePublishRequest.DelayMs` (omitted when zero).

   The consequence: **a request that already carries an elided
   trailer cannot be extended with a second bare trailer.** A frame
   carrying `(DelayMs=0, Future=5)` would be byte-identical to one
   carrying `(DelayMs=5)`. Any further extension of such a request
   must be length-prefixed or tagged so the fields stay
   distinguishable. Decoders MUST treat a trailer shorter than the
   field's width as absent rather than as a malformed frame.

## Reserved header keys

The `holocron.*` prefix on `Record.Headers` keys is reserved for
broker-internal metadata. v1 clients MUST NOT set these keys on
outbound records (the broker will interpret them); the broker may
set them on records it returns.

| Key | Meaning |
|---|---|
| `holocron.producer.id` | Producer instance ID (idempotent production). |
| `holocron.producer.seq` | Per-partition monotonic sequence (big-endian u64). |
| `holocron.object.kind` | Object store record kind (`meta`/`chunk`). |
| `holocron.binding.topic` | Source pub/sub topic a bound queue copy came from (ADR-0008). |

Any other key is user-defined and round-trips untouched.

## Extension policy

The following may change in a v1-compatible way:

- **Add a new field at the end of a request/response.** v1 decoders
  ignore it; new clients/brokers see it. See contract rule 7 above
  before appending to a request that already carries an elided
  optional trailer.
- **Add a new opcode** from the reserved range (`0x1A` upward).
- **Add a new status code** from the reserved range (`0xA0`
  upward).
- **Add a new credential kind** (allocate the next `CredentialKind`
  byte).
- **Add a new reserved `holocron.*` header key.**

The following break v1 and require v2:

- Inserting a field in the middle of a body.
- Removing or renaming any field.
- Changing a field's width, endianness, or semantics.
- Recycling a retired opcode or status code.

## Negotiating future revisions

v1 does **not** specify in-band negotiation. The handshake already
carries `WireVersion`; a broker and client that disagree reject the
session with `StatusVersionMismatch`. v2, if and when it ships, will
either:

- bump `StableAPIVersion`, and SDKs built against v1 refuse to
  connect, or
- introduce a capability-advertisement step in the handshake so
  v1 and v2 clients can share one broker.

Either way, v1 clients continue to work against v1 brokers
indefinitely. The point of freezing v1 is that an SDK author writing
a decoder today can trust these bytes to still be these bytes in
five years.

## Validating an implementation

An SDK author validating a new implementation should:

1. Re-run `go run ./scripts/wire-capture` and diff against
   `wire-v1-examples.md`. If the hex changes without a documented
   extension, the Go side has drifted from the spec.
2. Run their own encode-then-decode-with-trailing-garbage test for
   every type, mirroring `proto/extensibility_test.go`.
3. Open-session handshake against a real broker with
   `WireVersion = 10`, `StableAPIVersion = 1`.
