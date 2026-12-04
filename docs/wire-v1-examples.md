# Wire v1 — byte-level examples

Generated from `scripts/wire-capture/main.go` against `proto.StableAPIVersion = 1`,
`proto.WireVersion = 10`. Regenerate with:

```
go run ./scripts/wire-capture --format=markdown > docs/wire-v1-examples.md
```

Each block shows the Encode output of a canonical instance of the
named type. SDK authors can cross-check their own encoders against
these bytes; if the hex diverges, one side is wrong.

A machine-readable version of the same data (JSON struct pairs + hex)
lives in [`wire-v1-fixtures.json`](wire-v1-fixtures.json) — load that
in an SDK test suite rather than parsing these dumps.

## HandshakeRequest

Client identifies itself with an API-key credential at connection open.

```
00000000  0a 01 00 00 00 0f 65 78  61 6d 70 6c 65 2d 61 70  |......example-ap|
00000010  69 2d 6b 65 79                                    |i-key|
```

## ProduceRequest

Single record append to topic "events", partition 0.

```
00000000  00 00 00 06 65 76 65 6e  74 73 00 00 00 00 00 00  |....events......|
00000010  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  |................|
00000020  00 01 6b 00 00 00 05 68  65 6c 6c 6f 00 00 00 00  |..k....hello....|
```

## ProduceResponse

Broker acknowledges offset 42.

```
00000000  00 00 00 00 00 00 00 2a                           |.......*|
```

## FetchRequest

Long-poll read from topic "events", partition 0, starting at offset 100, cap 32 records, 500 ms wait, LZ4 accepted.

```
00000000  00 00 00 06 65 76 65 6e  74 73 00 00 00 00 00 00  |....events......|
00000010  00 00 00 00 00 64 00 00  00 20 00 00 01 f4 01     |.....d... .....|
```

## CreateTopicRequest

Register a compacted topic "kv.config", 4 partitions, forever retention, 4 KiB segments.

```
00000000  00 00 00 09 6b 76 2e 63  6f 6e 66 69 67 00 00 00  |....kv.config...|
00000010  04 00 00 00 00 00 00 00  00 00 00 00 00 00 00 10  |................|
00000020  00 01                                             |..|
```

## HighWaterRequest

Ask for the next-to-append offset of topic "events", partition 2.

```
00000000  00 00 00 06 65 76 65 6e  74 73 00 00 00 02        |....events....|
```

## HighWaterResponse

Broker reports high-water = 1000.

```
00000000  00 00 00 00 00 00 03 e8                           |........|
```

## MetadataRequest

Ask for partition count of topic "events".

```
00000000  00 00 00 06 65 76 65 6e  74 73                    |....events|
```

## MetadataResponse

Broker reports partition count = 8.

```
00000000  00 00 00 08                                       |....|
```

