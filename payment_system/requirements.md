# Requirements — Real-Time Payment System

> **Target scale:** 1 million+ transactions per second (TPS) sustained, burst capacity up to 3× peak.  
> **Consistency guarantee:** Money is never lost, duplicated, or silently corrupted.

---

## 1. Functional Requirements

### 1.1 Payment Lifecycle

| # | Requirement | Priority |
|---|-------------|----------|
| F-01 | Initiate a payment with source account, destination account, amount, currency, and idempotency key | P0 |
| F-02 | Authorize payment — validate sender identity, check balance/credit limit, run fraud check | P0 |
| F-03 | Reserve (hold) funds on the sender's account atomically | P0 |
| F-04 | Debit sender ledger and credit recipient ledger in a double-entry transaction | P0 |
| F-05 | Confirm or decline payment and return a deterministic status to the caller | P0 |
| F-06 | Initiate refund or reversal for a settled transaction | P0 |
| F-07 | Support partial refunds | P1 |
| F-08 | Settle transactions with external bank / card networks (T+0 for RTP, T+1/T+2 for ACH/SWIFT) | P0 |
| F-09 | Reconcile internal ledger against external network statements on a scheduled basis | P0 |
| F-10 | Support multi-currency payments with real-time FX conversion | P1 |

### 1.2 Account & Wallet Management

| # | Requirement | Priority |
|---|-------------|----------|
| F-11 | Create, update, freeze, and close accounts | P0 |
| F-12 | Maintain per-account transaction history with cursor-based pagination | P0 |
| F-13 | Query real-time balance (current and available/reserved) | P0 |
| F-14 | Support virtual sub-accounts / wallets under a parent account | P1 |
| F-15 | Enforce per-account, per-user, and per-merchant transaction limits | P0 |

### 1.3 Notifications & Webhooks

| # | Requirement | Priority |
|---|-------------|----------|
| F-16 | Deliver real-time push/webhook notifications on payment state changes | P0 |
| F-17 | Retry failed webhook deliveries with exponential back-off (up to 24 h) | P0 |
| F-18 | Support SMS and email notification channels | P1 |

### 1.4 Fraud & Risk

| # | Requirement | Priority |
|---|-------------|----------|
| F-19 | Inline synchronous rules check (velocity, block-lists) in < 20 ms | P0 |
| F-20 | Async ML-based risk scoring fed from the event stream | P0 |
| F-21 | Automatically block accounts flagged above a risk threshold | P0 |
| F-22 | Provide a manual review queue for borderline-risk transactions | P1 |

### 1.5 Idempotency & Deduplication

| # | Requirement | Priority |
|---|-------------|----------|
| F-23 | Every mutating API call MUST accept a client-supplied idempotency key | P0 |
| F-24 | Identical idempotency keys within a 24-hour window return the cached response without re-processing | P0 |

### 1.6 Audit & Compliance

| # | Requirement | Priority |
|---|-------------|----------|
| F-25 | Immutable audit log for every state transition on every transaction | P0 |
| F-26 | Exportable transaction reports for regulatory submissions | P0 |
| F-27 | Support GDPR right-to-erasure on PII (pseudonymize, not delete ledger rows) | P1 |

---

## 2. Non-Functional Requirements

### 2.1 Performance

| Metric | Target | Notes |
|--------|--------|-------|
| Sustained throughput | ≥ 1,000,000 TPS | Measured at the API gateway |
| Burst capacity | ≥ 3,000,000 TPS for 60 s | Seasonal spikes (Black Friday, salary day) |
| Authorization latency p50 | < 30 ms | End-to-end from client to confirmed response |
| Authorization latency p99 | < 100 ms | SLA commitment to enterprise customers |
| Authorization latency p999 | < 150 ms | Hard ceiling; circuit-break above this |
| Balance query latency p99 | < 20 ms | Served from cache |
| Notification delivery | < 500 ms after settlement | Webhook first attempt |

### 2.2 Availability & Reliability

| Metric | Target |
|--------|--------|
| System availability (annualized) | 99.99% (≤ 52 min downtime/year) |
| Payment processing availability | 99.999% (≤ 5 min downtime/year) |
| RTO (Recovery Time Objective) | < 30 seconds (AZ failover), < 5 min (region failover) |
| RPO (Recovery Point Objective) | Zero — no committed transaction may be lost |
| Planned maintenance | Zero-downtime rolling deploys only |

### 2.3 Consistency & Correctness

- **Strong consistency** on account balances: reads must reflect the latest committed write (CP in CAP, not eventual).
- **Exactly-once** payment processing: a payment authorized exactly once must be debited exactly once, even under retries, failover, or network partitions.
- **Double-entry integrity**: at all times, the sum of all debits must equal the sum of all credits across the system.
- **Idempotent operations**: any API call replayed with the same idempotency key produces the same observable outcome.

### 2.4 Scalability

- All stateless services scale horizontally with zero manual intervention (Kubernetes HPA + KEDA).
- Data layer scales via hash-sharding on `account_id`; adding shards requires no downtime (online re-sharding).
- Kafka topic partitions scale to hundreds per topic; consumer groups scale independently.
- No single-shard hot-spot above 10% of total traffic without automatic rebalancing.

### 2.5 Security

| Requirement | Detail |
|-------------|--------|
| PCI-DSS Level 1 | Full compliance; tokenize PANs at the edge, raw card data never touches core services |
| Encryption in transit | TLS 1.3 externally; mTLS between all internal services |
| Encryption at rest | AES-256 for all persistent storage; KMS-managed keys |
| Key management | HSM-backed KMS (AWS KMS / HashiCorp Vault); annual key rotation |
| Zero-trust networking | Services communicate only via authenticated, authorized mTLS channels |
| Secret management | No secrets in environment variables or source code; Vault / Secrets Manager only |
| Input validation | All inputs validated and sanitized at the API gateway before reaching business logic |
| Rate limiting | Per-client, per-IP, per-account limits enforced at the gateway |

### 2.6 Data Durability

- All committed transactions replicated across ≥ 3 availability zones before acknowledging success.
- Ledger data retained indefinitely for regulatory compliance (7 years minimum in most jurisdictions).
- Event stream (Kafka) retention: 30 days hot, indefinitely in cold object storage (S3/GCS).
- Daily full backup + continuous WAL shipping for all databases.

### 2.7 Observability

- Distributed traces for 100% of payment transactions (sampled down to 10% for analytics, but full trace stored for any errored or slow request).
- SLO dashboards with automated alerting when p99 latency > 80 ms or error rate > 0.01%.
- Structured log with correlation IDs linking every log line to a transaction ID.
- On-call runbooks linked from every alert.

### 2.8 Compliance & Regulatory

| Standard | Scope |
|----------|-------|
| PCI-DSS Level 1 | Card payment processing |
| ISO 20022 | Interbank messaging format |
| GDPR / regional privacy laws | PII handling, data residency |
| AML / KYC | Anti-money-laundering checks, Know Your Customer onboarding |
| SOX (if applicable) | Financial reporting controls |
| Local central bank regulations | Per deployment region (e.g., RBI for India, FCA for UK) |

---

## 3. Out of Scope (v1)

- Consumer-facing mobile/web UI (only the backend platform)
- Cryptocurrency or blockchain settlement
- Buy-now-pay-later (BNPL) credit origination
- Card issuance (physical or virtual)
- Third-party payment gateway integrations beyond a reference adapter (Stripe, Adyen patterns documented but not built)

---

## 4. Assumptions

1. All accounts are pre-funded or have a defined credit facility before initiating payments.
2. FX rates are sourced from an external rate provider (not owned by this system in v1).
3. External bank network connectivity (ACH, SWIFT, SEPA, RTP) is via managed adapters abstracted behind an interface.
4. The deployment target is a managed Kubernetes environment (EKS / GKE / AKS) across ≥ 2 regions.
5. Peak sustained TPS figures assume uniform distribution across partitions; real-world distributions require hot-spot mitigation strategies documented in the design.
