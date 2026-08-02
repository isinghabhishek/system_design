# ADR-003: Apache Kafka as the Event Backbone

**Status:** Accepted  
**Date:** 2025-01-01  
**Deciders:** Platform Architecture Team

---

## Context

Services in this system need to communicate state changes to other services without creating tight synchronous coupling. Options considered:

1. **Synchronous RPC (gRPC / REST)** — orchestrator calls every downstream service directly
2. **Message queue (RabbitMQ, ActiveMQ)** — push-based delivery, acks, queues per consumer
3. **Event streaming (Apache Kafka)** — append-only log, consumers pull at their own pace
4. **Cloud-native messaging (AWS SQS/SNS, Google Pub/Sub)** — managed, less control

---

## Decision

**Apache Kafka (via Amazon MSK or Confluent Cloud in production) is the event backbone for all asynchronous inter-service communication.**

---

## Reasons

### Why not pure synchronous RPC?

At 1M TPS with services like notification, fraud ML, reconciliation, and settlement all consuming payment events:
- System throughput = throughput of the **slowest synchronous dependency**
- Any slow consumer (e.g., notification service dealing with a flaky webhook) directly slows down the payment path
- Fan-out (sending the same event to N services) requires the orchestrator to make N calls and wait for all of them
- A downstream service restart requires the orchestrator to handle retries with back-off

Synchronous RPC is used only for the latency-critical path (orchestrator → ledger, orchestrator → fraud sync rules). Everything else is async.

### Why not RabbitMQ?

RabbitMQ is excellent at < 100K messages/second and for complex routing patterns. At 1M TPS:
- Message storage is not an append-only log; messages are deleted on consumption — no replay capability
- Scaling requires complex cluster topologies (mirrored queues or quorum queues)
- No native support for consumer group scaling or partition-level ordering
- We need replay (for rebuilding fraud models, backfilling analytics) — RabbitMQ does not support this

### Why Kafka?

| Property | Kafka |
|----------|-------|
| Throughput | 1M+ msgs/sec per broker, scales horizontally |
| Ordering | Strict per-partition (we partition by account_id) |
| Replay | Consumers can re-read from any offset |
| Retention | Configurable (30 days hot; indefinitely in cold storage) |
| Exactly-once | Supported via idempotent producers + transactions |
| Consumer groups | Multiple independent consumer groups per topic |
| Partition scaling | Add partitions at any time |
| Ecosystem | Kafka Streams, Flink, Spark Structured Streaming all native |

**Partition key = `account_id`**: This ensures all events for a single account arrive at a consumer in strict order. This is essential for the fraud ML pipeline (which builds per-account behavioral profiles) and for the streaming reconciliation job.

**Exactly-once semantics:**
```
Producer: enable.idempotence=true + transactional.id + acks=all
Consumer: isolation.level=read_committed + manual offset commit after processing
Result:   A message is processed by consumers exactly once, even across broker/consumer failures
```

### Why not cloud-native messaging (SQS/SNS)?

- Vendor lock-in to a single cloud provider
- SQS does not guarantee ordering (FIFO queues do but have limited throughput)
- No replay capability (messages deleted after consumption)
- Kafka gives us the same managed experience (via MSK/Confluent) without lock-in

---

## Exactly-Once with Outbox Pattern

Kafka transactions alone only guarantee exactly-once delivery from producer to consumer. They do not guarantee that the DB write and the Kafka publish happen atomically.

We solve this with the **outbox pattern**:
1. Write ledger entries + outbox row in a single DB transaction
2. Separate relay process reads outbox and publishes to Kafka
3. On publish success: mark outbox row published

This guarantees: if the DB commit succeeds, the event will eventually be published. If the process crashes between DB commit and Kafka publish, the relay picks it up on restart.

---

## Topic Configuration

```
Replication factor: 3 (across 3 AZs)
min.insync.replicas: 2 (producer waits for 2 of 3 replicas)
Partitions (high-throughput topics): 128
Retention: 7–30 days depending on topic
Compression: lz4 (best balance of compression ratio and CPU cost)
Schema validation: Avro + Confluent Schema Registry (breaking schema changes blocked)
```

---

## Consequences

- All async consumers must be idempotent (Kafka guarantees at-least-once if consumer crashes before committing offset)
- Consumers must handle out-of-order messages within a consumer group rebalance window (rare but possible)
- Adding a new consumer of an existing topic requires no changes to the producer — loose coupling
- The Kafka cluster is a critical dependency; it must be multi-AZ and monitored closely (broker lag, under-replicated partitions)
- Kafka UI (Redpanda Console or Confluent Control Center) required for operational visibility
- Schema evolution must follow backward-compatible rules (adding optional fields is safe; removing or renaming is not)
