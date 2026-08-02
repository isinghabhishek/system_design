# ADR-004: Redis for Idempotency Key Storage and Hot Caches

**Status:** Accepted  
**Date:** 2025-01-01  
**Deciders:** Platform Architecture Team

---

## Context

The system requires multiple sub-millisecond data lookups on the hot path:

1. **Idempotency check** — before every payment, verify this key hasn't been processed (SETNX)
2. **Account balance cache** — serve balance reads without hitting the DB on every request
3. **Fraud velocity counters** — count transactions per account in sliding time windows
4. **Block-list membership** — O(1) check if an account/IP is on the fraud block-list
5. **Rate limiting counters** — per-client token bucket state

All of these must complete in < 1 ms. The alternatives are:
- The primary database (CockroachDB) — too slow (5–15 ms per lookup) and wastes DB resources
- Memcached — no data structures, no persistence, no atomic operations
- Redis — sub-ms operations, rich data structures, atomic operations via Lua scripts

---

## Decision

**Redis Cluster (16 shards minimum, scaling to 64 in production) is used for idempotency keys, balance caches, fraud velocity counters, block-lists, and rate limiting state.**

---

## Why Redis specifically?

### For idempotency keys
The critical operation is **atomic check-and-set**:
```
SETNX idempotency:{key} "PROCESSING" EX 86400
```
This is a single atomic operation — no race condition between "check if key exists" and "set the key". Neither Memcached nor any SQL database provides this atomically.

Redis `SETNX` guarantees: if two concurrent requests arrive with the same idempotency key, exactly one gets `(integer) 1` (key was new) and the other gets `(integer) 0` (key existed). This is the primitive that prevents duplicate payments.

### For balance cache
Redis Hash provides per-field get/set with atomic `HSET`/`HGET`. The Ledger Service updates the Redis balance in the same logical write path (via an async post-commit hook), ensuring the cache is always close to current. Cache TTL of 30 seconds is acceptable — the ledger is always the source of truth for authoritative balance.

### For fraud velocity counters
```lua
-- Sliding window counter (atomic Lua script)
local key = "fraud:velocity:" .. account_id .. ":" .. window_bucket
local count = redis.call("INCR", key)
redis.call("EXPIREAT", key, window_expiry)
return count
```
This pattern gives us per-account transaction counts in configurable time windows (60s, 1h, 24h) with a single Redis round-trip per check. No SQL query required.

### For block-lists
Redis Sets provide O(1) `SISMEMBER` checks regardless of set size. At 1M accounts in the block-list, the check is still sub-microsecond.

### For rate limiting
Redis provides the atomic increment and TTL operations needed for token bucket and sliding window rate limiting algorithms. Envoy's rate limit service also natively supports Redis as its backing store.

---

## Cluster Configuration

```
Shards:           16 (expandable to 64 without downtime via online resharding)
Replicas/shard:   1 (replica for failover, not read scaling — reads go to primary for consistency)
Persistence:      AOF with fsync=everysec (1s max data loss on crash — acceptable for caches)
Eviction policy:  volatile-lru (only evict keys with TTL set — protects permanent data)
Max memory:       Sized per shard; alerts at 70% memory usage
Sentinel/Cluster: Redis Cluster mode (automatic failover, no Sentinel needed)
```

### Why not Redis Sentinel?

Redis Cluster mode provides both sharding and automatic failover in a single topology. Sentinel requires a separate Sentinel quorum and does not provide sharding — we would need a separate sharding layer (Twemproxy, Envoy, or application-level). Cluster mode is simpler operationally.

---

## Data Durability Trade-offs

Redis is **not** the source of truth for any financial data. It is a cache and coordination layer:

| Data | Source of truth | Redis role |
|------|----------------|-----------|
| Idempotency keys | Redis (24h TTL) | **Is** the source of truth for deduplication |
| Account balances | CockroachDB | Read-through cache |
| Fraud counters | Redis (short TTL) | Best-effort; counter loss on crash accepted |
| Block-lists | PostgreSQL (admin DB) | Cache of DB state; DB is authoritative |

For idempotency keys: a Redis cluster failure during the 24-hour window could theoretically allow a duplicate payment if a client retries. Mitigation: the Ledger Service's `payments.idempotency_key` unique index in CockroachDB is a second line of defense. The DB unique constraint will reject the duplicate write even if Redis missed it.

---

## Consequences

- Redis Cluster requires application-level awareness of slot hashing (`{hash_tag}` pattern for multi-key operations)
- Lua scripts used for atomic multi-key operations must be carefully designed to avoid slot-crossing
- Redis memory must be monitored closely; unexpected key proliferation can cause eviction of critical keys
- All Redis operations have timeouts configured in the client (100 ms max for cache miss path, 5 ms for hot path)
- Redis Cluster is a Tier-1 dependency for the payment hot path — it must be in the on-call runbook
- Cache invalidation strategy must be documented per data type; stale reads are acceptable for balance cache but not for idempotency keys
