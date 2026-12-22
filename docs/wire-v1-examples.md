# Wire v1 — byte-level examples

Generated from `scripts/wire-capture/main.go` against `proto.StableAPIVersion = 1`,
`proto.WireVersion = 12`. Regenerate with:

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
00000000  0c 01 00 00 00 0f 65 78  61 6d 70 6c 65 2d 61 70  |......example-ap|
00000010  69 2d 6b 65 79                                    |i-key|
```

## HandshakeRequest+ClientID

Same handshake carrying the optional trailing clientID. Omitted when empty, so the entry above is byte-identical to a pre-clientID client.

```
00000000  0c 01 00 00 00 0f 65 78  61 6d 70 6c 65 2d 61 70  |......example-ap|
00000010  69 2d 6b 65 79 00 00 00  0f 6f 72 64 65 72 73 2d  |i-key....orders-|
00000020  69 6e 67 65 73 74 2d 37                           |ingest-7|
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

## FetchResponse

Two records on topic "events", codec=None. Each record is framed with a 4-byte length prefix and a trailing CRC32C.

```
00000000  00 00 00 00 02 00 00 00  20 00 00 00 00 00 00 00  |........ .......|
00000010  64 00 00 01 8b cf e5 68  00 00 00 00 02 6b 31 00  |d......h.....k1.|
00000020  00 00 02 76 31 00 00 00  00 09 c4 d2 29 00 00 00  |...v1.......)...|
00000030  20 00 00 00 00 00 00 00  65 00 00 01 8b cf e5 6b  | .......e......k|
00000040  e8 00 00 00 02 6b 32 00  00 00 02 76 32 00 00 00  |.....k2....v2...|
00000050  00 2c 47 57 16                                    |.,GW.|
```

## FetchResponse_LZ4

Two records on topic "events", codec=LZ4. The payload (count u32 + framed records) is LZ4-block compressed; the wire layout is [codec=1][uncompressedLen u32][compressed bytes]. Values are intentionally repetitive so the compressor emits LZ4 rather than falling back to codec=None.

```
00000000  01 00 00 00 90 f0 09 00  00 00 02 00 00 00 3e 00  |..............>.|
00000010  00 00 00 00 00 00 c8 00  00 01 8b cf e5 6f d0 18  |.............o..|
00000020  00 8f 6b 31 00 00 00 20  61 61 02 00 0b 87 00 00  |..k1... aa......|
00000030  00 00 1f 69 04 69 46 00  12 c9 46 00 20 73 b8 5e  |...i.iF...F. s.^|
00000040  00 2f 6b 32 46 00 09 00  02 00 c0 61 61 61 61 00  |./k2F......aaaa.|
00000050  00 00 00 76 38 3b 2d                              |...v8;-|
```

## ProduceBatchRequest

Append three inline records to topic "events", partition 0, codec=None. Records are inline (no framing / no CRC) — the CRC framing only applies on the Fetch response side.

```
00000000  00 00 00 06 65 76 65 6e  74 73 00 00 00 00 00 00  |....events......|
00000010  00 00 03 00 00 00 00 00  00 00 00 00 00 00 00 00  |................|
00000020  00 00 00 00 00 00 01 61  00 00 00 01 31 00 00 00  |.......a....1...|
00000030  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  |................|
00000040  00 00 00 00 01 62 00 00  00 01 32 00 00 00 00 00  |.....b....2.....|
00000050  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  |................|
00000060  00 00 01 63 00 00 00 01  33 00 00 00 00           |...c....3....|
```

## ProduceBatchResponse

Broker acknowledges a 3-record batch starting at offset 100.

```
00000000  00 00 00 00 00 00 00 64  00 00 00 03              |.......d....|
```

## CommitRequest

Consumer group "analytics" commits offset 500 for topic "events", partition 2. Response is a bare Status byte via the frame layer.

```
00000000  00 00 00 09 61 6e 61 6c  79 74 69 63 73 00 00 00  |....analytics...|
00000010  06 65 76 65 6e 74 73 00  00 00 02 00 00 00 00 00  |.events.........|
00000020  00 01 f4                                          |...|
```

## JoinGroupRequest

Member with empty ID joins group "analytics" with interest in topic "events". The broker assigns a MemberID on first join and returns partition assignments in JoinGroupResponse.

```
00000000  00 00 00 09 61 6e 61 6c  79 74 69 63 73 00 00 00  |....analytics...|
00000010  00 00 00 00 01 00 00 00  06 65 76 65 6e 74 73     |.........events|
```

## JoinGroupResponse

Broker assigns member-id "m1" at generation 3 with two partition assignments. CommittedOffset=-1 (NoOffset) means the partition has never been committed under this group.

```
00000000  00 00 00 02 6d 31 00 00  00 03 00 00 00 02 00 00  |....m1..........|
00000010  00 06 65 76 65 6e 74 73  00 00 00 00 00 00 00 00  |..events........|
00000020  00 00 00 64 00 00 00 06  65 76 65 6e 74 73 00 00  |...d....events..|
00000030  00 01 ff ff ff ff ff ff  ff ff                    |..........|
```

## HeartbeatRequest

Long-poll heartbeat for member "m1" at generation 3 in group "analytics", waiting up to 30s for a rebalance signal. MaxWaitMs=0 preserves the historical fire-and-forget semantic.

```
00000000  00 00 00 09 61 6e 61 6c  79 74 69 63 73 00 00 00  |....analytics...|
00000010  02 6d 31 00 00 00 03 00  00 75 30                 |.m1......u0|
```

## HeartbeatResponse

Broker signals a rebalance is pending — the member must rejoin on the next cycle.

```
00000000  01                                                |.|
```

## LeaveGroupRequest

Member "m1" deregisters cleanly from group "analytics". Response is a bare Status byte via the frame layer.

```
00000000  00 00 00 09 61 6e 61 6c  79 74 69 63 73 00 00 00  |....analytics...|
00000010  02 6d 31                                          |.m1|
```

## ListTopicsRequest

Admin lists every topic the broker knows about. The request body is empty.

```

```

## UpdateTopicConfigRequest

Admin tunes topic "events" retention to 14d and segment size to 256 MiB without recreating it. PartitionCount is NOT modifiable. Response is a bare Status byte via the frame layer.

```
00000000  00 00 00 06 65 76 65 6e  74 73 00 00 00 00 48 19  |....events....H.|
00000010  08 00 00 00 00 00 10 00  00 00                    |..........|
```

## DeleteTopicRequest

Admin removes topic "events" and every record on it. Response is a bare Status byte via the frame layer.

```
00000000  00 00 00 06 65 76 65 6e  74 73                    |....events|
```

## ListGroupsRequest

Admin lists every consumer group the manager knows about. Request body is empty.

```

```

## ListGroupOffsetsRequest

Admin asks the manager for group "analytics"'s committed cursor on every (topic, partition) it has touched.

```
00000000  00 00 00 09 61 6e 61 6c  79 74 69 63 73           |....analytics|
```

## ListGroupOffsetsResponse

Group "analytics" cursors on 3 (topic, partition) pairs. events/0 is caught up (committed=HighWater=1000). events/1 has lag=50. audit/0 is assigned but never committed (Committed=NoOffset=-1).

```
00000000  00 00 00 03 00 00 00 06  65 76 65 6e 74 73 00 00  |........events..|
00000010  00 00 00 00 00 00 00 00  03 e8 00 00 00 00 00 00  |................|
00000020  03 e8 00 00 00 06 65 76  65 6e 74 73 00 00 00 01  |......events....|
00000030  00 00 00 00 00 00 03 b6  00 00 00 00 00 00 03 e8  |................|
00000040  00 00 00 05 61 75 64 69  74 00 00 00 00 ff ff ff  |....audit.......|
00000050  ff ff ff ff ff 00 00 00  00 00 00 00 2a           |............*|
```

## DeleteGroupRequest

Admin drops consumer group "backfill" from the broker's registry. Response is a bare Status byte via the frame layer.

```
00000000  00 00 00 08 62 61 63 6b  66 69 6c 6c              |....backfill|
```

## FetchSegmentChunkRequest

Backup tool reads 1 MiB from the .log file of the segment at base=1000 on topic "events", partition 0, starting 65536 bytes in. kind=0 is SegmentLog; kind=1 would be SegmentIdx.

```
00000000  00 00 00 06 65 76 65 6e  74 73 00 00 00 00 00 00  |....events......|
00000010  00 00 00 00 03 e8 00 00  00 00 00 00 01 00 00 00  |................|
00000020  10 00 00                                          |...|
```

## FetchSegmentChunkResponse

Broker returns 8 bytes (the magic "HOLOCRON" header of the referenced .log file). Fewer bytes than MaxBytes signal end-of-file at the segment's listed size.

```
00000000  00 00 00 08 48 4f 4c 4f  43 52 4f 4e              |....HOLOCRON|
```

## ListSegmentsRequest

Operator asks broker for the segment manifest of topic "events", partition 0. Used by mirroring / backup tools to enumerate segment files before pulling bytes via FetchSegmentChunk.

```
00000000  00 00 00 06 65 76 65 6e  74 73 00 00 00 00        |....events....|
```

## ListSegmentsResponse

Three segments in ascending base-offset order; the highest-base is the broker's currently active segment (base=2000, 32 KiB written so far). Earlier two are sealed at 1 MiB apiece. Each entry is (base (i64), logSize (i64), idxSize (i64)).

```
00000000  00 00 00 03 00 00 00 00  00 00 00 00 00 00 00 00  |................|
00000010  00 10 00 00 00 00 00 00  00 00 10 00 00 00 00 00  |................|
00000020  00 00 03 e8 00 00 00 00  00 10 00 00 00 00 00 00  |................|
00000030  00 00 10 00 00 00 00 00  00 00 07 d0 00 00 00 00  |................|
00000040  00 00 80 00 00 00 00 00  00 00 02 00              |............|
```

## AddVoterRequest

Operator asks the leader to admit node-4 at 10.0.0.4:9094 as a voter. Leader-only — followers respond StatusNotLeader. Response body is a bare Status byte via the frame layer.

```
00000000  00 00 00 06 6e 6f 64 65  2d 34 00 00 00 0d 31 30  |....node-4....10|
00000010  2e 30 2e 30 2e 34 3a 39  30 39 34                 |.0.0.4:9094|
```

## RemoveVoterRequest

Operator asks the leader to evict node-3 from the Raft config. Leader-only — followers respond StatusNotLeader. Response body is a bare Status byte via the frame layer.

```
00000000  00 00 00 06 6e 6f 64 65  2d 33                    |....node-3|
```

## ClusterMembersRequest

Operator asks a broker for the current Raft voter roster. Request body is empty; any node can serve it (routed locally).

```

```

## ClusterMembersResponse

Three-voter cluster: node-1 through node-3, each at 10.0.0.x:9094. Per-voter tuples are (id (u32-string), addr (u32-string)).

```
00000000  00 00 00 03 00 00 00 06  6e 6f 64 65 2d 31 00 00  |........node-1..|
00000010  00 0d 31 30 2e 30 2e 30  2e 31 3a 39 30 39 34 00  |..10.0.0.1:9094.|
00000020  00 00 06 6e 6f 64 65 2d  32 00 00 00 0d 31 30 2e  |...node-2....10.|
00000030  30 2e 30 2e 32 3a 39 30  39 34 00 00 00 06 6e 6f  |0.0.2:9094....no|
00000040  64 65 2d 33 00 00 00 0d  31 30 2e 30 2e 30 2e 33  |de-3....10.0.0.3|
00000050  3a 39 30 39 34                                    |:9094|
```

## ClusterStatusRequest

Operator asks a broker to report its Raft leader view. Request body is empty.

```

```

## ClusterStatusResponse

Responding broker (node-2) reports it is a follower and names the current leader as node-1 at 10.0.0.1:9094.

```
00000000  00 00 00 06 6e 6f 64 65  2d 32 00 00 00 00 06 6e  |....node-2.....n|
00000010  6f 64 65 2d 31 00 00 00  0d 31 30 2e 30 2e 30 2e  |ode-1....10.0.0.|
00000020  31 3a 39 30 39 34                                 |1:9094|
```

## DescribeGroupRequest

Admin asks the manager for the full member/assignment detail of consumer group "analytics".

```
00000000  00 00 00 09 61 6e 61 6c  79 74 69 63 73           |....analytics|
```

## DescribeGroupResponse

Full per-member detail for consumer group "analytics" at generation 7. Two members own 3 partitions between them on topics "events" + "audit".

```
00000000  00 00 00 09 61 6e 61 6c  79 74 69 63 73 00 00 00  |....analytics...|
00000010  07 00 00 00 02 00 00 00  06 65 76 65 6e 74 73 00  |.........events.|
00000020  00 00 05 61 75 64 69 74  00 00 00 02 00 00 00 03  |...audit........|
00000030  6d 2d 31 00 00 00 02 00  00 00 06 65 76 65 6e 74  |m-1........event|
00000040  73 00 00 00 00 00 00 00  06 65 76 65 6e 74 73 00  |s........events.|
00000050  00 00 01 00 00 00 03 6d  2d 32 00 00 00 01 00 00  |.......m-2......|
00000060  00 05 61 75 64 69 74 00  00 00 00                 |..audit....|
```

## ListGroupsResponse

Two groups: "analytics" (gen 7, 3 members, subscribed to "events" + "audit") and "backfill" (gen 1, 1 member, subscribed to "events" only).

```
00000000  00 00 00 02 00 00 00 09  61 6e 61 6c 79 74 69 63  |........analytic|
00000010  73 00 00 00 07 00 00 00  03 00 00 00 02 00 00 00  |s...............|
00000020  06 65 76 65 6e 74 73 00  00 00 05 61 75 64 69 74  |.events....audit|
00000030  00 00 00 08 62 61 63 6b  66 69 6c 6c 00 00 00 01  |....backfill....|
00000040  00 00 00 01 00 00 00 01  00 00 00 06 65 76 65 6e  |............even|
00000050  74 73                                             |ts|
```

## ListTopicsResponse

Two topics: "events" (4 partitions, 7d retention, 128 MiB segments, owned by tenant "team-a") and "audit" (1 partition, 30d retention, 64 MiB segments, unowned/operator-visible).

```
00000000  00 00 00 02 00 00 00 06  65 76 65 6e 74 73 00 00  |........events..|
00000010  00 04 00 00 00 00 24 0c  84 00 00 00 00 00 08 00  |......$.........|
00000020  00 00 00 00 00 06 74 65  61 6d 2d 61 00 00 00 05  |......team-a....|
00000030  61 75 64 69 74 00 00 00  01 00 00 00 00 9a 7e c8  |audit.........~.|
00000040  00 00 00 00 00 04 00 00  00 00 00 00 00           |.............|
```

## QueuePublishRequest

Append one record to queue "orders" for immediate delivery. DelayMs is zero, so no delay trailer is emitted and these bytes are identical to a pre-delay client's frame.

```
00000000  00 00 00 06 6f 72 64 65  72 73 00 00 00 00 00 00  |....orders......|
00000010  00 00 00 00 00 00 00 00  00 00 00 00 00 07 6f 72  |..............or|
00000020  64 65 72 2d 31 00 00 00  08 7b 22 69 64 22 3a 31  |der-1....{"id":1|
00000030  7d 00 00 00 00                                    |}....|
```

## QueuePublishRequest+DelayMs

Same publish deferred by 15 minutes (SQS DelaySeconds parity). DelayMs is an 8-byte big-endian trailer after the record; a broker predating the field ignores it. NOTE: because the zero value is elided, this trailer is NOT positional — a future field on this request must be length-prefixed or tagged, not appended as another bare trailer.

```
00000000  00 00 00 06 6f 72 64 65  72 73 00 00 00 00 00 00  |....orders......|
00000010  00 00 00 00 00 00 00 00  00 00 00 00 00 07 6f 72  |..............or|
00000020  64 65 72 2d 31 00 00 00  08 7b 22 69 64 22 3a 31  |der-1....{"id":1|
00000030  7d 00 00 00 00 00 00 00  00 00 0d bb a0           |}............|
```

## QueuePublishRequest+MessageGroup

Same publish tagged with message group "cust-7" for per-group delivery affinity (SQS FIFO MessageGroupId parity). The group rides as the reserved holocron.queue.group record header, NOT as a request trailer — the DelayMs note above is why: a second bare trailer on this request would be ambiguous once the first one elides. Any SDK can request affinity by appending this header.

```
00000000  00 00 00 06 6f 72 64 65  72 73 00 00 00 00 00 00  |....orders......|
00000010  00 00 00 00 00 00 00 00  00 00 00 00 00 07 6f 72  |..............or|
00000020  64 65 72 2d 31 00 00 00  08 7b 22 69 64 22 3a 31  |der-1....{"id":1|
00000030  7d 00 00 00 01 00 00 00  14 68 6f 6c 6f 63 72 6f  |}........holocro|
00000040  6e 2e 71 75 65 75 65 2e  67 72 6f 75 70 00 00 00  |n.queue.group...|
00000050  06 63 75 73 74 2d 37                              |.cust-7|
```

## QueueConsumeResponse

One delivery of an ungrouped record: HasMessage=1, then DeliveryID (u64), DeliveryCount (u32), DeadlineAtUnixNanos (u64), then the record. MessageGroup is empty and therefore elided, so these bytes are identical to a pre-affinity broker's frame.

```
00000000  01 00 00 00 00 00 00 00  2a 00 00 00 01 17 97 9c  |........*.......|
00000010  fe 36 2a 00 00 00 00 00  00 00 00 00 00 00 00 00  |.6*.............|
00000020  00 00 00 00 00 00 00 00  07 6f 72 64 65 72 2d 31  |.........order-1|
00000030  00 00 00 08 7b 22 69 64  22 3a 31 7d 00 00 00 00  |....{"id":1}....|
```

## QueueConsumeResponse+MessageGroup

Same delivery, reporting the message group it belongs to. MessageGroup is a length-prefixed string trailer after the record, elided when empty — so, like DelayMs, it is NOT positional: a future field here must be tagged rather than appended as another bare trailer. The group is reported explicitly rather than read back off the record headers, which the queue WAL does not persist.

```
00000000  01 00 00 00 00 00 00 00  2a 00 00 00 01 17 97 9c  |........*.......|
00000010  fe 36 2a 00 00 00 00 00  00 00 00 00 00 00 00 00  |.6*.............|
00000020  00 00 00 00 00 00 00 00  07 6f 72 64 65 72 2d 31  |.........order-1|
00000030  00 00 00 08 7b 22 69 64  22 3a 31 7d 00 00 00 00  |....{"id":1}....|
00000040  00 00 00 06 63 75 73 74  2d 37                    |....cust-7|
```

