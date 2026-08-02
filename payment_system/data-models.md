# Data Models — Real-Time Payment System

> All monetary values are stored as `NUMERIC(20,6)` — never floating point. 6 decimal places covers every global currency denomination including crypto-adjacent use cases. The integer part supports up to 14 digits (more than enough for any single transaction).

---

## 1. Core Database Schema (CockroachDB / PostgreSQL-compatible SQL)

### 1.1 Accounts

```sql
CREATE TABLE accounts (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  external_ref    VARCHAR(128) UNIQUE NOT NULL,       -- merchant/bank-assigned reference
  account_type    VARCHAR(32) NOT NULL,               -- PERSONAL, BUSINESS, MERCHANT, FLOAT
  status          VARCHAR(32) NOT NULL DEFAULT 'ACTIVE', -- ACTIVE, FROZEN, CLOSED, PENDING_KYC
  owner_id        UUID NOT NULL,                      -- FK → users.id
  currency        CHAR(3) NOT NULL,                   -- ISO 4217 (USD, EUR, GBP, ...)
  parent_id       UUID REFERENCES accounts(id),       -- for sub-accounts / wallets
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  metadata        JSONB DEFAULT '{}'::JSONB,          -- extensible key-value for per-account config

  INDEX idx_accounts_owner (owner_id),
  INDEX idx_accounts_status (status),
  INDEX idx_accounts_external_ref (external_ref)
);
```

### 1.2 Account Balances (materialized, derived from ledger_entries)

```sql
-- This is a CACHE/materialized view, NOT the source of truth.
-- Source of truth is ledger_entries.
-- Updated atomically in the same DB transaction as ledger_entries writes.
CREATE TABLE account_balances (
  account_id         UUID PRIMARY KEY REFERENCES accounts(id),
  available_balance  NUMERIC(20,6) NOT NULL DEFAULT 0,
  reserved_balance   NUMERIC(20,6) NOT NULL DEFAULT 0,
  total_balance      NUMERIC(20,6) GENERATED ALWAYS AS (available_balance + reserved_balance) STORED,
  currency           CHAR(3) NOT NULL,
  version            BIGINT NOT NULL DEFAULT 0,        -- optimistic concurrency control
  last_entry_id      UUID,                             -- last ledger_entry that modified this
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### 1.3 Payments

```sql
CREATE TABLE payments (
  id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  idempotency_key   VARCHAR(256) NOT NULL,
  status            VARCHAR(32) NOT NULL,    -- see PaymentStatus enum below
  payment_type      VARCHAR(32) NOT NULL,    -- TRANSFER, PAYMENT, REVERSAL, REFUND
  source_account_id UUID NOT NULL REFERENCES accounts(id),
  dest_account_id   UUID NOT NULL REFERENCES accounts(id),
  amount            NUMERIC(20,6) NOT NULL,
  currency          CHAR(3) NOT NULL,
  fx_rate           NUMERIC(20,10),          -- if cross-currency; null for same-currency
  source_amount     NUMERIC(20,6),           -- in source currency (if cross-currency)
  source_currency   CHAR(3),
  description       VARCHAR(512),
  reference_id      UUID REFERENCES payments(id), -- for reversals/refunds: original payment
  initiated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  authorized_at     TIMESTAMPTZ,
  settled_at        TIMESTAMPTZ,
  failed_at         TIMESTAMPTZ,
  failure_reason    VARCHAR(512),
  risk_score        NUMERIC(5,4),            -- 0.0000 – 1.0000 from fraud engine
  metadata          JSONB DEFAULT '{}'::JSONB,

  UNIQUE INDEX idx_payments_idempotency (idempotency_key),
  INDEX idx_payments_source  (source_account_id, initiated_at DESC),
  INDEX idx_payments_dest    (dest_account_id, initiated_at DESC),
  INDEX idx_payments_status  (status),
  INDEX idx_payments_settled (settled_at DESC) WHERE settled_at IS NOT NULL
) PARTITION BY HASH(source_account_id); -- hash-shard across DB nodes
```

**PaymentStatus state machine:**
```
INITIATED → VALIDATING → FRAUD_CHECK → AUTHORIZED → FUNDS_RESERVED
         → SETTLING → SETTLED → EXTERNALLY_SETTLED
         → FAILED (from any state except SETTLED)
         → REVERSED (from SETTLED only)
         → REFUNDED (from SETTLED or EXTERNALLY_SETTLED)
```

### 1.4 Ledger Entries (append-only, immutable, double-entry)

```sql
-- NEVER UPDATE OR DELETE rows in this table.
-- This is the financial source of truth.
CREATE TABLE ledger_entries (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  payment_id      UUID NOT NULL REFERENCES payments(id),
  account_id      UUID NOT NULL REFERENCES accounts(id),
  entry_type      VARCHAR(16) NOT NULL, -- DEBIT, CREDIT, RESERVE, RELEASE
  amount          NUMERIC(20,6) NOT NULL CHECK (amount > 0),
  currency        CHAR(3) NOT NULL,
  balance_after   NUMERIC(20,6) NOT NULL,     -- snapshot for auditability
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  entry_seq       BIGINT NOT NULL,            -- monotonically increasing per account

  INDEX idx_ledger_account_time (account_id, created_at DESC),
  INDEX idx_ledger_payment      (payment_id),
  INDEX idx_ledger_seq          (account_id, entry_seq)
) PARTITION BY HASH(account_id);
```

**Double-entry invariant check (run via reconciliation):**
```sql
-- For any time range, sum of debits must equal sum of credits
SELECT
  SUM(CASE WHEN entry_type = 'DEBIT'  THEN amount ELSE 0 END) AS total_debits,
  SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE 0 END) AS total_credits,
  SUM(CASE WHEN entry_type = 'DEBIT'  THEN amount ELSE 0 END) -
  SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE 0 END) AS imbalance
FROM ledger_entries
WHERE currency = 'USD';
-- Expected: imbalance = 0.000000
```

### 1.5 Outbox (transactional outbox for Kafka publishing)

```sql
CREATE TABLE outbox (
  id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  topic        VARCHAR(128) NOT NULL,       -- Kafka topic name
  partition_key VARCHAR(256) NOT NULL,      -- usually account_id or payment_id
  event_type   VARCHAR(128) NOT NULL,       -- e.g. payment.settled
  payload      JSONB NOT NULL,
  published    BOOLEAN NOT NULL DEFAULT false,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ,
  retry_count  INT NOT NULL DEFAULT 0,

  INDEX idx_outbox_unpublished (published, created_at) WHERE published = false
);
-- Relay polls: SELECT * FROM outbox WHERE published = false ORDER BY created_at LIMIT 1000
-- After publish: UPDATE outbox SET published=true, published_at=now() WHERE id IN (...)
```

### 1.6 Users & KYC

```sql
CREATE TABLE users (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  external_id     VARCHAR(256) UNIQUE NOT NULL,  -- from identity provider
  email           VARCHAR(512) UNIQUE NOT NULL,
  phone           VARCHAR(32),
  full_name       VARCHAR(256),                   -- PII: encrypted at rest
  kyc_status      VARCHAR(32) NOT NULL DEFAULT 'PENDING',
                                                  -- PENDING, VERIFIED, REJECTED, REVIEW
  kyc_verified_at TIMESTAMPTZ,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### 1.7 Payment Limits

```sql
CREATE TABLE payment_limits (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  scope_type      VARCHAR(32) NOT NULL,  -- ACCOUNT, USER, MERCHANT, GLOBAL
  scope_id        UUID NOT NULL,         -- references the scoped entity
  limit_type      VARCHAR(32) NOT NULL,  -- DAILY_AMOUNT, DAILY_COUNT, SINGLE_AMOUNT
  currency        CHAR(3) NOT NULL,
  limit_value     NUMERIC(20,6) NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

  UNIQUE INDEX idx_limits_scope_type (scope_type, scope_id, limit_type, currency)
);
```

### 1.8 Audit Log (append-only)

```sql
CREATE TABLE audit_log (
  id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  entity_type  VARCHAR(64) NOT NULL,   -- PAYMENT, ACCOUNT, USER, LIMIT
  entity_id    UUID NOT NULL,
  action       VARCHAR(64) NOT NULL,   -- CREATED, UPDATED, STATUS_CHANGED, etc.
  actor_id     UUID,                   -- user or service that performed the action
  actor_type   VARCHAR(32) NOT NULL,   -- USER, SERVICE, SYSTEM
  before_state JSONB,
  after_state  JSONB,
  ip_address   INET,
  trace_id     VARCHAR(128),
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),

  INDEX idx_audit_entity (entity_type, entity_id, created_at DESC)
);
```

---

## 2. Redis Data Structures

### 2.1 Idempotency Keys
```
Key:   idempotency:{idempotency_key}
Type:  String (JSON serialized)
TTL:   86400 seconds (24 hours)
Value: {"status":"COMPLETED","payment_id":"...","response_code":200,"response_body":{...}}

Operations:
  SET NX: SETNX idempotency:{key} "PROCESSING" EX 86400
  Update on complete: SET idempotency:{key} {json_result} KEEPTTL
```

### 2.2 Account Balance Cache
```
Key:   balance:{account_id}
Type:  Hash
TTL:   30 seconds
Fields:
  available   → "1234.560000"
  reserved    → "100.000000"
  currency    → "USD"
  version     → "42"
  updated_at  → "1704067200"
```

### 2.3 Fraud Velocity Counters (sliding window)
```
-- Transaction count in last 60s
Key:   fraud:velocity:count:{account_id}:{window_bucket}
Type:  String (integer)
TTL:   120 seconds
Value: 14   (14 transactions in this 60s window)

-- Transaction amount in last 24h  
Key:   fraud:velocity:amount_24h:{account_id}
Type:  String (numeric)
TTL:   86400 seconds
Value: "45230.00"
```

### 2.4 Block-Lists
```
Key:   fraud:blocklist:accounts
Type:  Set
Value: {account_id_1, account_id_2, ...}
TTL:   none (managed entries)

Key:   fraud:blocklist:ips
Type:  Set
Value: {ip_1, ip_2, ...}
```

### 2.5 Latest Fraud ML Risk Scores
```
Key:   fraud:risk:{account_id}
Type:  Hash
TTL:   3600 seconds (1 hour)
Fields:
  score        → "0.0234"   (0–1, higher = riskier)
  model_ver    → "v2.3.1"
  scored_at    → "1704067200"
  flags        → "VELOCITY_HIGH,NEW_DEVICE"
```

### 2.6 Rate Limiting (token bucket)
```
Key:   ratelimit:client:{client_id}
Type:  Hash
TTL:   60 seconds (auto-expires)
Fields:
  tokens       → "9500"       (remaining tokens)
  last_refill  → "1704067200" (unix timestamp)
```

---

## 3. Kafka Topic Schemas (Avro)

### 3.1 PaymentInitiated
```json
{
  "type": "record",
  "name": "PaymentInitiated",
  "namespace": "com.payments.events.v1",
  "fields": [
    {"name": "event_id",        "type": "string"},
    {"name": "payment_id",      "type": "string"},
    {"name": "idempotency_key", "type": "string"},
    {"name": "source_account_id", "type": "string"},
    {"name": "dest_account_id",   "type": "string"},
    {"name": "amount",          "type": {"type": "bytes", "logicalType": "decimal", "precision": 20, "scale": 6}},
    {"name": "currency",        "type": "string"},
    {"name": "payment_type",    "type": "string"},
    {"name": "initiated_at",    "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "trace_id",        "type": "string"},
    {"name": "metadata",        "type": ["null", "string"], "default": null}
  ]
}
```

### 3.2 PaymentSettled
```json
{
  "type": "record",
  "name": "PaymentSettled",
  "namespace": "com.payments.events.v1",
  "fields": [
    {"name": "event_id",            "type": "string"},
    {"name": "payment_id",          "type": "string"},
    {"name": "source_account_id",   "type": "string"},
    {"name": "dest_account_id",     "type": "string"},
    {"name": "amount",              "type": {"type": "bytes", "logicalType": "decimal", "precision": 20, "scale": 6}},
    {"name": "currency",            "type": "string"},
    {"name": "debit_entry_id",      "type": "string"},
    {"name": "credit_entry_id",     "type": "string"},
    {"name": "settled_at",          "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "risk_score",          "type": ["null", "float"], "default": null},
    {"name": "trace_id",            "type": "string"}
  ]
}
```

### 3.3 PaymentFailed
```json
{
  "type": "record",
  "name": "PaymentFailed",
  "namespace": "com.payments.events.v1",
  "fields": [
    {"name": "event_id",        "type": "string"},
    {"name": "payment_id",      "type": "string"},
    {"name": "source_account_id", "type": "string"},
    {"name": "failure_reason",  "type": "string"},
    {"name": "failure_code",    "type": "string"},
    {"name": "failed_at_stage", "type": "string"},
    {"name": "failed_at",       "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "trace_id",        "type": "string"}
  ]
}
```

### 3.4 LedgerEntry
```json
{
  "type": "record",
  "name": "LedgerEntryCreated",
  "namespace": "com.payments.events.v1",
  "fields": [
    {"name": "event_id",      "type": "string"},
    {"name": "entry_id",      "type": "string"},
    {"name": "payment_id",    "type": "string"},
    {"name": "account_id",    "type": "string"},
    {"name": "entry_type",    "type": {"type": "enum", "name": "EntryType", "symbols": ["DEBIT","CREDIT","RESERVE","RELEASE"]}},
    {"name": "amount",        "type": {"type": "bytes", "logicalType": "decimal", "precision": 20, "scale": 6}},
    {"name": "currency",      "type": "string"},
    {"name": "balance_after", "type": {"type": "bytes", "logicalType": "decimal", "precision": 20, "scale": 6}},
    {"name": "entry_seq",     "type": "long"},
    {"name": "created_at",    "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}
```

---

## 4. Protobuf API Contracts

### 4.1 Payment Service (payment-orchestrator)
```protobuf
syntax = "proto3";
package payments.v1;

service PaymentService {
  rpc InitiatePayment(InitiatePaymentRequest) returns (PaymentResponse);
  rpc GetPayment(GetPaymentRequest) returns (PaymentResponse);
  rpc ReversePayment(ReversePaymentRequest) returns (PaymentResponse);
  rpc RefundPayment(RefundPaymentRequest) returns (PaymentResponse);
}

message InitiatePaymentRequest {
  string idempotency_key      = 1;
  string source_account_id    = 2;
  string destination_account_id = 3;
  Money  amount               = 4;
  string description          = 5;
  map<string, string> metadata = 6;
}

message PaymentResponse {
  string      payment_id   = 1;
  PaymentStatus status     = 2;
  Money        amount      = 3;
  google.protobuf.Timestamp initiated_at = 4;
  google.protobuf.Timestamp settled_at   = 5;
  string       failure_reason = 6;
}

message Money {
  string currency     = 1;  // ISO 4217
  int64  units        = 2;  // whole units (dollars, euros...)
  int32  nanos        = 3;  // fractional units (0–999,999,999)
}

enum PaymentStatus {
  PAYMENT_STATUS_UNSPECIFIED = 0;
  INITIATED                  = 1;
  AUTHORIZED                 = 2;
  SETTLED                    = 3;
  FAILED                     = 4;
  REVERSED                   = 5;
  REFUNDED                   = 6;
}
```

### 4.2 Ledger Service
```protobuf
syntax = "proto3";
package ledger.v1;

service LedgerService {
  rpc ReserveFunds(ReserveFundsRequest) returns (ReserveFundsResponse);
  rpc SettlePayment(SettlePaymentRequest) returns (SettlePaymentResponse);
  rpc ReleaseFunds(ReleaseFundsRequest) returns (ReleaseFundsResponse);
  rpc GetBalance(GetBalanceRequest) returns (GetBalanceResponse);
  rpc GetTransactionHistory(GetTransactionHistoryRequest) returns (GetTransactionHistoryResponse);
}

message ReserveFundsRequest {
  string payment_id  = 1;
  string account_id  = 2;
  Money  amount      = 3;
}

message SettlePaymentRequest {
  string payment_id         = 1;
  string source_account_id  = 2;
  string dest_account_id    = 3;
  Money  amount             = 4;
}

message GetBalanceResponse {
  string account_id         = 1;
  Money  available_balance  = 2;
  Money  reserved_balance   = 3;
  Money  total_balance      = 4;
  int64  version            = 5;
  google.protobuf.Timestamp as_of = 6;
}
```

### 4.3 Fraud Rules Engine
```protobuf
syntax = "proto3";
package fraud.v1;

service FraudService {
  rpc CheckTransaction(FraudCheckRequest) returns (FraudCheckResponse);
}

message FraudCheckRequest {
  string payment_id         = 1;
  string source_account_id  = 2;
  string dest_account_id    = 3;
  Money  amount             = 4;
  string client_ip          = 5;
  string device_fingerprint = 6;
  map<string, string> context = 7;
}

message FraudCheckResponse {
  FraudDecision decision   = 1;  // ALLOW, BLOCK, REVIEW
  float         risk_score = 2;  // 0.0–1.0
  repeated string flags    = 3;  // e.g. ["VELOCITY_HIGH", "NEW_DEVICE"]
  string         reason    = 4;
}

enum FraudDecision {
  FRAUD_DECISION_UNSPECIFIED = 0;
  ALLOW                      = 1;
  BLOCK                      = 2;
  REVIEW                     = 3;
}
```

---

## 5. Entity Relationship Diagram (textual)

```
users ──────────────< accounts >──────────────┐
                         │                    │
                         │ (parent_id)         │
                         └─────────────────── ┘ (sub-accounts)
                         │
                    account_balances (1:1 with accounts)
                         │
payments >───────────────┤
  (source_account_id)    │
  (dest_account_id)      │
         │               │
         └────────────< ledger_entries
                         (account_id, payment_id)

payments ──────────────< outbox (event relay)
audit_log ─────────────> any entity (polymorphic)
payment_limits ────────> accounts / users / merchants (polymorphic via scope_type)
```

---

## 6. Sharding Reference

| Table | Shard Key | Shard Count | Strategy |
|-------|-----------|-------------|----------|
| `ledger_entries` | `account_id` | 256 | Hash partition |
| `payments` | `source_account_id` | 256 | Hash partition |
| `account_balances` | `account_id` | 256 | Hash partition (co-located with ledger) |
| `outbox` | `partition_key` | 64 | Hash partition |
| `audit_log` | `entity_id` | 64 | Hash partition |

Co-locating `ledger_entries` and `account_balances` on the same shard by `account_id` ensures the ledger write transaction (entries + balance update) is always single-shard — no cross-shard coordination needed on the hot path.
