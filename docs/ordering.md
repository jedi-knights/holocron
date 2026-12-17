# Choosing an ordering primitive

Holocron can deliver messages in order two different ways, in two
different tiers. They are not interchangeable, and picking the wrong
one costs either throughput or features. This guide is the decision.

## The short answer

| You need | Use | Why |
|---|---|---|
| Ordering, and nothing else | **Log tier** — a topic with a keyed partitioner | Cheapest, replayable, highest throughput |
| Ordering **plus** visibility timeout / delivery counts / dead-letter routing | **Queue tier** — `sdk.WithMessageGroup` | One primitive instead of two systems |
| Ordering across *everything* | Neither — Holocron has no global order | See "What neither gives you" |

If you are migrating from **Kafka**, you want the log tier. If you are
migrating from **SQS FIFO**, you want the queue tier.

## Log tier: ordering by partition key

A log topic guarantees order *within a partition*. The default
partitioner hashes `Record.Key`, so every record sharing a key lands on
one partition and is read back in publish order.

```go
p, err := sdk.NewProducer(transport) // DefaultPartitioner hashes the key
if err != nil {
    return err
}
offset, err := p.Send(ctx, "orders", proto.Record{
    Key:   []byte("cust-7"), // every cust-7 record is ordered
    Value: body,
})
```

**What you get:** replay from any offset, retention-window history,
the highest throughput of the three tiers, and ordering that costs
nothing extra — it is a property of the partition, not a lock.

**What you give up:** a consumer group member owns a whole partition,
so a slow record blocks every key on that partition, not just its own.
There is no per-message redelivery, no visibility timeout, and no
dead-letter queue — a poison record is handled by the consumer or not
at all.

## Queue tier: ordering by message group

A queue message group guarantees order *within the group* by holding
back the group's remaining messages while one of its messages is in
flight.

```go
err := qc.Publish(ctx, proto.Record{Value: body}, sdk.WithMessageGroup("cust-7"))
```

Over the wire — from any SDK — the same thing is the reserved
`holocron.queue.group` record header. `holocronctl` exposes it as
`queue publish --group cust-7`.

**What you get:** strict in-group order under competing consumers,
*plus* the whole queue tier — visibility timeout, delivery counts,
dead-letter routing, per-message delay. Distinct groups still deliver
in parallel, so ordering costs throughput only inside a group, and a
poison message blocks one group rather than one partition.

**What you give up:** no replay — a queue message is gone once acked.
And throughput *within* one group is bounded by round-trip ack latency,
because only one of the group's messages is in flight at a time. That
is the real cost of this primitive, and it is why the guidance above
says to use the log tier when ordering is all you need.

A note on SQS FIFO parity, since it is the obvious comparison: this
matches SQS's `MessageGroupId` *semantics*, not its throughput
engineering. SQS scales FIFO by spreading groups across partitions
(and, in high-throughput mode, far past the 300 TPS per-API-action
default), so a fair reading is that both systems scale ordered
delivery by adding groups rather than by speeding one up. Do not
choose Holocron here expecting a single ordered group to go faster.

## Mixing them

Grouped and ungrouped records coexist on one queue. Ungrouped records
keep the original unordered competing-consumer behaviour and pay
nothing for the groups beside them — so you can order the 5% of your
traffic that needs it without slowing the other 95%.

## What neither gives you

**Global ordering across partitions or across groups.** This is a
deliberate design rule, not a gap: a total order across a cluster
requires a single serialization point, which is the bottleneck
Holocron exists to avoid. Code that assumes two different keys, two
different partitions, or two different message groups arrive in a
known relative order is incorrect. If you need a total order, use one
partition or one group and accept the throughput of one writer.

## Durability of the group

A message group is persisted in the queue's write-ahead log, so
affinity survives a broker restart: a group does not silently
downgrade to unordered delivery on recovery. An in-flight grouped
delivery recovers as the head of its group again (its consumer cannot
have survived the restart), which is the same thing a visibility
timeout would do, applied immediately so the group never stalls.

## See also

- [`data-model.md`](data-model.md) — record, topic, partition, offset
- [`multimodel/decisions/0012-ordering-enforcement-per-partition.md`](multimodel/decisions/0012-ordering-enforcement-per-partition.md) — why ordering is broker-enforced
- [`wire-v1.md`](wire-v1.md) — the reserved `holocron.queue.group` header
