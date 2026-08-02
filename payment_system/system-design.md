# System Design — Real-Time Payment System

> **Goal:** Handle 1M+ TPS with p99 authorization latency < 100 ms, zero money loss, and 99.999% availability on the payment path.

---

## 1. Architecture Overview

```
                          ┌─────────────────────────────────────────────────────┐
                          │                  CLIENTS                             │
                          │   Mobile Apps · Web · Merchant SDKs · Partner APIs  │
                          └──────────────────────┬──────────────────────────────┘
                                                 │ HTTPS / TLS 1.3
                          ┌──────────────────────▼──────────────────────────────┐
                          │               CDN / DDoS Shield                      │
                          │           (Cloudflare / AWS Shield)                  │
                          └──────────────────────┬──────────────────────────────┘
                                                 │
                          ┌──────────────────────▼──────────────────────────────┐
                          │                 API GATEWAY LAYER                    │
                          │   Rate Limiting · Auth (JWT/mTLS) · TLS Termination  │
                          │   Request Routing · API Versioning · WAF             │
                          │            (Envoy + Kong / AWS API GW)               │
                          └──────┬─────────────────────────┬────────────────────┘
                                 │                         │
               ┌─────────────────▼──────┐     ┌───────────▼──────────────────┐
               │   IDEMPOTENCY SERVICE   │     │     PAYMENT ORCHESTRATOR     │
               │  Redis Cluster SETNX    │────▶│   Saga State Machine (gRPC)  │
               │  24h TTL per key        │     │   Stateless · HPA on K8s     │
               └─────────────────────────┘     └──┬──────────┬───────────┬───┘
                                                  │          │           │
                        ┌─────────────────────────▼──┐  ┌────▼────┐  ┌──▼──────────────┐
                        │      FRAUD / RISK ENGINE    │  │ LEDGER  │  │  ACCOUNT SERVICE │
                        │  Sync rules check < 20 ms   │  │SERVICE  │  │  Balance queries │
                        │  Async ML scoring (Flink)   │  │(CockroachDB│  (Redis cache)  │
                        └─────────────────────────────┘  │sharded) │  └─────────────────┘
                                                         └────┬────┘
                                                              │ Outbox Pattern
                          ┌───────────────────────────────────▼─────────────────────────┐
                          │                     KAFKA EVENT BACKBONE                      │
                          │   Partitioned by account_id · Exactly-once · RF=3            │
                          │   Topics: payments.initiated · payments.authorized ·          │
                          │           payments.settled · payments.failed · ledger.entries │
                          └────┬──────────────┬────────────────┬────────────────┬────────┘
                               │              │                │                │
                    ┌──────────▼───┐  ┌───────▼───────┐ ┌─────▼──────┐ ┌──────▼──────────┐
                    │ NOTIFICATION │  │  FRAUD ML     │ │SETTLEMENT  │ │  RECONCILIATION  │
                    │   SERVICE    │  │  PIPELINE     │ │  SERVICE   │ │    SERVICE       │
                    │Push·SMS·Email│  │  (Flink)      │ │ACH/SWIFT   │ │  Spark batch     │
                    └──────────────┘  └───────────────┘ │/RTP adaptr │ │  + streaming     │
                                                         └────────────┘ └──────────────────┘
```

---

## 2. Component Deep Dives

### 2.1 API Gateway

**Responsibilities:**
- TLS 1.3 termination for external traffic; issues mTLS certs for internal service-to-service calls
- JWT validation (RS256) and OAuth 2.0 / API-key auth for partner integrations
- Per-client and per-IP rate limiting (token bucket algorithm) stored in Redis
- Request routing to orchestrator based on payment type (domestic/international/RTP)
- WAF rules blocking known attack patterns (SQL injection, oversized payloads)
- Request/response logging with a globally unique `trace-id` injected into every request

**Technology:** Envoy Proxy (data plane) + Kong Gateway (control plane)  
**Scaling:** Kubernetes HPA; stateless — scale from 10 to 1000 pods in under 60 s  
**Key config:**
```yaml
rate_limit:
  per_client_rps: 10_000
  per_ip_rps: 1_000
  burst_multiplier: 3x_for_60s
connection_timeout: 5s
request_timeout: 2s   # fail fast; don't queue behind a slow dependency
```

---

### 2.2 Idempotency Service

The most important correctness layer in the entire system.

**Flow:**
```
Client sends POST /v1/payments with header: Idempotency-Key: <uuid>
   │
   ▼
Redis: SETNX idempotency:<key> "PROCESSING" EX 86400   ← atomic check-and-set
   │
   ├── Key did NOT exist → proceed, store result on completion
   └── Key EXISTS with result → return cached response immediately (no reprocessing)
       Key EXISTS with "PROCESSING" → return 409 Conflict (request in-flight)
```

**Why Redis and not the DB?**  
The idempotency check must complete in < 1 ms to avoid adding meaningful latency to every request. Redis single-node ops at this scale run at ~1 µs; a database round-trip is 1–5 ms minimum.

**Data stored per key:**
```json
{
  "key": "uuid-v4",
  "status": "COMPLETED",
  "payment_id": "pay_xyz",
  "response_code": 200,
  "response_body": { "...": "..." },
  "created_at": "2025-01-01T00:00:00Z",
  "expires_at": "2025-01-02T00:00:00Z"
}
```

**Sharding:** Redis Cluster, 16 shards, key hashed by the idempotency key UUID → uniform distribution.

---

### 2.3 Payment Orchestrator

The brain of the system. Coordinates the payment saga without holding any state itself.

**Saga Steps (happy path):**
```
1. VALIDATE       → schema/business rule validation
2. IDEMPOTENCY    → check Redis (already done at gateway, double-checked here)
3. AUTHORIZE      → call Account Service: confirm sender exists and is active
4. FRAUD_CHECK    → call Fraud Engine: synchronous rules check (< 20 ms)
5. RESERVE_FUNDS  → Ledger Service: create a reservation/hold on sender balance
6. SETTLE_LEDGER  → Ledger Service: write debit + credit entries atomically
7. PUBLISH_EVENT  → Outbox relay publishes payment.settled to Kafka
8. RESPOND        → return PaymentResponse to caller
```

**Compensating transactions (rollback on failure):**
```
Step fails at:    Compensation:
FRAUD_CHECK   →   Release reservation (if any), emit payment.declined
RESERVE_FUNDS →   No-op (reservation not created), emit payment.declined
SETTLE_LEDGER →   Release reservation, emit payment.failed
PUBLISH_EVENT →   Outbox guarantees eventual publish; no manual compensation needed
```

**Implementation:**
- Stateless gRPC service (HTTP/2, proto3 contracts)
- Saga state persisted in the Ledger DB (not in orchestrator memory) — so any pod can resume
- Timeouts per step: 20 ms fraud check, 50 ms ledger write, 5 ms account lookup
- If any timeout exceeded → fail fast, trigger compensation, return error to caller

---

### 2.4 Fraud & Risk Engine

Two-tier architecture to keep hot-path latency low while still running sophisticated models.

**Tier 1 — Synchronous Rules (< 20 ms, inline):**
- Velocity checks: > N transactions in last 60 s for this account?
- Amount limits: > configured daily/weekly limit?
- Block-list: sender/receiver on a known fraud list?
- Geographic anomaly: first-time country for this account?
- Rules stored in Redis as pre-computed sets and counters; no DB query needed

**Tier 2 — Async ML Scoring (post-authorization):**
- Consumes `payments.authorized` Kafka topic
- Apache Flink streaming job, stateful operators keyed by `account_id`
- Feature store: last 30-day transaction graph, device fingerprints, behavioral patterns
- Model: gradient boosting (XGBoost) for batch-scored features + neural net for sequence patterns
- Output written back to `fraud.risk_scores` Kafka topic and Redis risk profile cache
- If score exceeds threshold → auto-block account + alert + manual review queue
- Tier 1 reads the latest Tier 2 score from Redis cache on every request → feedback loop

**Why this split?**  
Full ML inference (30–200 ms) on the synchronous path at 1M TPS is infeasible. Rules cover the vast majority of clear fraud cases immediately; ML handles subtle long-tail patterns asynchronously.

---

### 2.5 Ledger Service

The most correctness-critical service. Where the actual money lives.

#### Double-Entry Bookkeeping
Every payment produces exactly two immutable ledger entries:
```
DEBIT  sender_account    amount  USD  payment_id  timestamp
CREDIT receiver_account  amount  USD  payment_id  timestamp
```
Balances are never stored as a mutable field — they are derived by summing entries (with a maintained materialized balance for performance). This makes corruption auditable and reversible.

#### Sharding Strategy
```
Shard key: hash(account_id) % num_shards
Number of shards: 256 (allows up to ~4000 TPS/shard at CockroachDB's safe limit)
Cross-shard transaction: handled via CockroachDB's distributed serializable transactions
                         (uses 2PC internally but exposed as a standard SQL transaction)
```

#### Concurrency Control
- **Optimistic concurrency** with a `version` column on the account balance materialized view
- On conflict (two concurrent debits): retry with exponential back-off (max 3 retries, then fail)
- **Serializable isolation** at the DB level for all balance-modifying transactions
- **Pessimistic locking** (`SELECT FOR UPDATE`) only for high-value or cross-currency transactions

#### Outbox Pattern
```
BEGIN TRANSACTION;
  INSERT INTO ledger_entries (debit_row);
  INSERT INTO ledger_entries (credit_row);
  UPDATE account_balances SET balance = ..., version = version + 1 WHERE ...;
  INSERT INTO outbox (event_type='payment.settled', payload=..., published=false);
COMMIT;

-- Separate outbox relay process (runs async):
SELECT * FROM outbox WHERE published = false ORDER BY created_at LIMIT 1000;
-- Publish to Kafka
-- UPDATE outbox SET published = true WHERE id IN (...);
```
This guarantees the DB and the event stream are always in sync. Without this pattern, a crash between "write DB" and "publish to Kafka" creates silent inconsistency.

#### Schema (simplified)
```sql
-- Core ledger (append-only, never updated)
CREATE TABLE ledger_entries (
  id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  payment_id    UUID NOT NULL,
  account_id    UUID NOT NULL,
  entry_type    ENUM('DEBIT','CREDIT','RESERVE','RELEASE') NOT NULL,
  amount        NUMERIC(20,6) NOT NULL,
  currency      CHAR(3) NOT NULL,
  balance_after NUMERIC(20,6) NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  INDEX (account_id, created_at DESC)
) PARTITION BY HASH(account_id);

-- Materialized balance (for fast reads, derived from ledger_entries)
CREATE TABLE account_balances (
  account_id        UUID PRIMARY KEY,
  available_balance NUMERIC(20,6) NOT NULL,
  reserved_balance  NUMERIC(20,6) NOT NULL DEFAULT 0,
  currency          CHAR(3) NOT NULL,
  version           BIGINT NOT NULL DEFAULT 0,
  updated_at        TIMESTAMPTZ NOT NULL
);
```

---

### 2.6 Kafka Event Backbone

The scaling lever that decouples every service from every other service.

#### Topic Design
| Topic | Partition Key | Retention | Consumers |
|-------|--------------|-----------|-----------|
| `payments.initiated` | `account_id` | 7 days | orchestrator, fraud |
| `payments.authorized` | `payment_id` | 7 days | fraud ML, notifications |
| `payments.settled` | `account_id` | 30 days | notifications, reconciliation, analytics |
| `payments.failed` | `payment_id` | 30 days | notifications, alerts |
| `payments.reversed` | `payment_id` | 30 days | ledger, notifications |
| `ledger.entries` | `account_id` | 30 days | analytics, reconciliation |
| `fraud.risk_scores` | `account_id` | 7 days | fraud engine feedback |
| `notifications.outbox` | `user_id` | 3 days | notification service |

#### Exactly-Once Semantics
```
Producer side:
  enable.idempotence=true          ← deduplicates producer retries
  transactional.id=<service-name>  ← enables Kafka transactions
  acks=all                         ← wait for all ISR replicas

Consumer side:
  isolation.level=read_committed   ← only read committed transactions
  enable.auto.commit=false         ← manual offset commit after processing
  max.poll.interval.ms=300000      ← avoid spurious rebalances on slow processing
```

#### Partition Count
```
1M TPS target
Each Kafka partition handles ~50K msgs/sec comfortably
Partitions needed: 1,000,000 / 50,000 = 20 partitions minimum
Use 128 partitions per high-throughput topic for headroom and rebalance flexibility
```

---

### 2.7 Account Service

**Responsibilities:** Account CRUD, real-time balance reads (from cache), limit enforcement.

**Caching strategy:**
```
Write path: Ledger Service writes balance → also writes to Redis with key account:balance:<id>
Read path:  Account Service reads from Redis (< 1 ms)
           On cache miss → read from DB, repopulate cache
           Cache TTL: 30 s (stale balance acceptable for reads; ledger is the source of truth)
```

**Limit enforcement:**
- Per-account daily/weekly limits stored as Redis counters with sliding window TTL
- Limit check is atomic: `INCRBY` + `EXPIREAT` in a single Lua script

---

### 2.8 Settlement Service

Handles the external leg: getting money in/out of the banking network.

**Supported rails:**
| Rail | Speed | Use case |
|------|-------|---------|
| RTP (FedNow / TCH RTP) | Real-time (< 30 s) | Domestic US |
| ACH | T+1 / T+2 | Domestic US batch |
| SEPA Instant | Real-time (< 10 s) | EU |
| SWIFT GPI | Same-day to T+2 | International |

**Architecture:**
- Consumes `payments.settled` Kafka topic
- Batches transactions by destination bank, rail, and settlement window
- Formats messages as ISO 20022 XML
- Sends via secured SFTP / HTTPS to bank network adapters
- Adapter per rail (strategy pattern) — easy to add new rails without changing core logic
- On settlement confirmation → publishes `payments.externally_settled` to Kafka
- On settlement failure → triggers reconciliation investigation workflow

---

### 2.9 Notification Service

**Flow:** Consumes `notifications.outbox` Kafka topic → fan out to push/webhook/SMS/email.

**Webhook delivery:**
```
1. Attempt delivery with 5 s timeout
2. On failure: schedule retry at 30s, 2m, 10m, 1h, 4h, 24h (exponential back-off)
3. After 24h with no success → dead-letter queue + alert
4. Delivery tracked in Redis (attempt count, last attempt timestamp)
5. HMAC-SHA256 signature on payload so merchant can verify authenticity
```

---

### 2.10 Reconciliation Service

The offline safety net. Finds anything the real-time system missed.

**Two modes:**
1. **Streaming reconciliation:** Flink job consuming both `ledger.entries` and the settlement service's confirmation events. Detects mismatches within minutes.
2. **Batch reconciliation:** Daily Spark job that joins the full internal ledger against external bank statements (CSV/ISO 20022 files). Flags any unmatched items for investigation.

**Invariants checked:**
- Sum of all DEBITs == Sum of all CREDITs across all time (double-entry invariant)
- Every settled payment has a corresponding external settlement confirmation
- No orphaned reservations older than 24 h

---

## 3. Data Flow: Single Payment End-to-End

```
t=0ms    Client → API Gateway: POST /v1/payments {idempotency_key, amount, from, to}
t=1ms    Gateway: rate limit check (Redis), JWT validation, inject trace-id
t=2ms    Idempotency Service: SETNX in Redis → key is new, proceed
t=3ms    Payment Orchestrator: validate schema, enrich request
t=5ms    Account Service: verify sender/receiver accounts are active (Redis cache hit)
t=8ms    Fraud Engine (sync): velocity + block-list check (Redis counters)
t=12ms   Ledger Service: reserve funds → BEGIN TX, write RESERVE entry, UPDATE balance
t=15ms   Ledger Service: settle → write DEBIT + CREDIT entries, write outbox row, COMMIT TX
t=16ms   Orchestrator: return PaymentResponse to gateway
t=17ms   Gateway → Client: HTTP 200 {payment_id, status: SETTLED}

t=18ms   Outbox relay: read outbox row, publish payment.settled to Kafka
t=20ms   Notification Service: consume event → send webhook to merchant (async)
t=30ms   Fraud ML pipeline: consume event → run deep risk scoring (async)
t=500ms  Settlement Service: batch + send to bank network (async)
```

**Total synchronous latency: ~17 ms (well inside p99 < 100 ms target)**

---

## 4. Scaling Strategy

### Throughput math
```
1M TPS target

API Gateway:        1,000 pods × 1,000 RPS/pod = 1M RPS
Orchestrator:       500 pods × 2,000 TPS/pod   = 1M TPS
Ledger writes:      256 shards × 4,000 TPS/shard = 1.024M TPS  ← the hard limit
Kafka throughput:   128 partitions × 50MB/s/partition → well above requirement
Redis (idempotency):16 shards × 100K ops/s/shard = 1.6M ops/s
```

### Auto-scaling triggers
| Service | Scale trigger | Scale-up time |
|---------|--------------|---------------|
| API Gateway | CPU > 60% or RPS > 800/pod | 30 s |
| Orchestrator | CPU > 70% or queue depth | 45 s |
| Ledger Service | CPU > 60% | 45 s |
| Fraud Engine (sync) | Latency p99 > 15 ms | 30 s |
| Notification Service | Kafka consumer lag > 10K | 60 s |

---

## 5. Fault Tolerance

### Multi-AZ / Multi-Region
```
Primary Region (e.g., us-east-1):
  AZ-a: full stack replica
  AZ-b: full stack replica
  AZ-c: full stack replica (Kafka controller, DB leader can be here)

DR Region (e.g., us-west-2):
  Standby stack, async replicated
  RTO < 5 min (DNS failover + warm standby)
  RPO = 0 for committed transactions (sync replication for ledger DB)
```

### Circuit Breakers
Every synchronous service call is wrapped in a circuit breaker (Resilience4j / Envoy):
```
Closed state:   Normal operation
Open state:     Short-circuit after 50% error rate in 10 s window → return fast error
Half-open:      Allow 5 test requests; close if successful
```

### Bulkheads
Fraud engine, settlement service, and notification service each run in separate thread pools. A spike in notification delivery failures cannot exhaust orchestrator threads.

### Dead-Letter Queues
Every Kafka consumer writes messages that fail after 3 retries to a DLQ topic. Separate monitoring alerts on DLQ depth > 0.

---

## 6. Security Architecture

```
Internet → [Cloudflare WAF + DDoS] → [API Gateway mTLS termination]
                                           ↓
                              [Zero-trust internal network]
                              All services: mTLS + SPIFFE/SPIRE identity
                              No service trusts another without valid cert
                                           ↓
                         [HashiCorp Vault] ← all secrets, DB creds, API keys
                         [AWS KMS / CloudHSM] ← encryption keys
```

**PCI-DSS scope reduction:**
- Card numbers (PANs) tokenized at the gateway by a dedicated Tokenization Service
- Token ↔ PAN mapping stored in a PCI-scoped vault, isolated network segment
- No other service ever sees a raw PAN — they only work with tokens
- Token format: preserves BIN (first 6 digits) and last 4 for display, rest replaced

---

## 7. Observability Stack

```
Services → OpenTelemetry SDK → OTel Collector
                                    ├── Traces   → Jaeger (100% payment traces, 10% sampled others)
                                    ├── Metrics  → Prometheus → Grafana dashboards
                                    └── Logs     → Loki / OpenSearch (structured JSON + trace_id)

Alerting: Grafana Alertmanager → PagerDuty
SLO tracking: Pyrra (Prometheus-based SLO burn-rate alerts)
```

**Key dashboards:**
- Payment funnel: initiated → authorized → settled → externally settled (funnel drop-off)
- p50/p99/p999 latency per service with SLO overlay
- Kafka consumer lag per consumer group
- Ledger DB shard latency and replication lag
- Fraud block rate and false-positive rate

---

## 8. Key Design Decisions Summary

| Decision | Choice | Reason |
|----------|--------|--------|
| Consistency model for balances | CP (strong consistency) | Wrong balance is never recoverable; downtime is |
| Distributed transaction pattern | Saga + compensation | 2PC doesn't scale across 256 DB shards |
| Event streaming | Kafka | Proven at scale, exactly-once semantics, replay |
| Ledger DB | CockroachDB (distributed SQL) | SQL semantics + horizontal sharding + ACID |
| Idempotency store | Redis Cluster | Sub-millisecond SETNX, TTL support |
| Hot balance cache | Redis | Sub-ms reads; ledger DB is source of truth |
| Internal communication | gRPC / HTTP2 | Multiplexing, binary encoding, streaming support |
| Fraud architecture | Sync rules + async ML | ML inference too slow for synchronous hot path |
| Settlement | Rail adapters behind interface | Supports multiple networks; easy to extend |
| Secret management | HashiCorp Vault | Dynamic secrets, automatic rotation, audit log |
