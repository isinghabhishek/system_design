# ADR-002: CockroachDB as the Ledger Database

**Status:** Accepted  
**Date:** 2025-01-01  
**Deciders:** Platform Architecture Team

---

## Context

The ledger is the financial source of truth. It needs to:
- Handle 1M+ TPS of writes (ledger entries + balance updates)
- Provide serializable ACID transactions (two concurrent debits on the same account must never both succeed against insufficient funds)
- Scale horizontally without a single-writer bottleneck
- Survive multi-AZ and multi-region failures with zero data loss
- Support standard SQL for auditability, reporting, and developer familiarity

We evaluated: PostgreSQL (single instance + read replicas), MySQL (same), Vitess (MySQL sharding), CockroachDB, YugabyteDB, Google Spanner, and Apache Cassandra.

---

## Decision

**We will use CockroachDB as the primary data store for the ledger, account balances, and payments tables, sharded by `account_id`.**

---

## Reasons

### Why not single-instance PostgreSQL?

PostgreSQL on the best hardware tops out at ~50,000–100,000 TPS for write-heavy workloads. At 1M TPS, a single PostgreSQL instance is not viable regardless of vertical scaling. Read replicas help reads but do nothing for write throughput.

### Why not Vitess (MySQL sharding)?

Vitess provides sharding on top of MySQL and is used at YouTube scale. However:
- Cross-shard transactions require application-level coordination (no cross-shard ACID)
- Operational complexity is significantly higher
- No native geo-distribution or automatic re-sharding

### Why not Apache Cassandra?

Cassandra is excellent for high-throughput writes but:
- Does not support multi-row ACID transactions (this is a hard requirement for double-entry bookkeeping)
- No serializable isolation — eventual consistency is not acceptable for account balances (see ADR-005 CAP tradeoff)
- Balance calculations require materializing aggregates in application code, not DB-enforced constraints

### Why CockroachDB?

| Property | CockroachDB |
|----------|-------------|
| ACID transactions | Full serializable isolation, cross-shard |
| Write throughput | Scales horizontally; 256 shards × ~4K TPS/shard = ~1M TPS |
| PostgreSQL wire protocol | Yes — existing Go/Python SQL clients work unchanged |
| Geo-distribution | Native multi-region with survival goals |
| Zero-downtime scaling | Online re-sharding, no downtime |
| Automatic replication | Raft-based, configurable RF, synchronous replicas |
| Hash sharding | Native `PARTITION BY HASH(account_id)` |

CockroachDB uses the Raft consensus protocol per range (shard). This gives us synchronous replication across AZs — a committed write has been acknowledged by a quorum of nodes in ≥ 2 AZs before returning success. RPO = 0.

### Why not YugabyteDB?

YugabyteDB is a close equivalent and an acceptable alternative. CockroachDB was selected based on:
- More mature operational tooling and managed cloud offering (CockroachDB Serverless / Dedicated)
- Stronger consistency guarantees by default (no need to configure consistency level per query)
- Better documentation and larger ecosystem at the time of evaluation

YugabyteDB remains a viable fallback if CockroachDB pricing becomes prohibitive.

### Why not Google Spanner?

Spanner is architecturally ideal (TrueTime, external consistency). However:
- Vendor lock-in to GCP — we need multi-cloud portability
- Cost at 1M TPS scale is significantly higher than self-managed CockroachDB
- Less control over placement and latency tuning

---

## Sharding Design

```
Hash partition on account_id → 256 partitions
Each partition maps to a CockroachDB range
Ranges distributed across nodes; node count scales with traffic

Co-location: ledger_entries and account_balances partitioned identically on account_id
→ debit/credit entries and balance update for the same account are always on the same node
→ no cross-shard coordination on the hot path
```

---

## Consequences

- Team must learn CockroachDB-specific operational patterns (zone configs, range management)
- Cross-shard transactions (payments between accounts on different shards) incur a coordination penalty (~10–20 ms extra latency); acceptable given p99 < 100 ms target
- Schema design must always consider the shard key — `PARTITION BY HASH(account_id)` on `ledger_entries` and `payments`
- No stored procedures; all business logic lives in application code
- Run `SHOW RANGES` regularly to detect hot-spot shards and rebalance
- CockroachDB Dedicated (managed) is preferred for production; self-managed for cost-sensitive deployments
