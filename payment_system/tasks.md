# Implementation Tasks — Real-Time Payment System

> Tasks are organized in phases. Each phase is deployable independently and delivers a working slice of functionality. Complete each phase before moving to the next — later phases assume the foundations from earlier ones are stable.

---

## Phase 0 — Foundations & Infrastructure
*Goal: Everything runs locally; the skeleton compiles and deploys.*

### P0-01: Repository & Toolchain Setup
- [ ] Initialize monorepo with `go.work` linking all Go modules
- [ ] Set up `buf` for protobuf compilation and linting
- [ ] Create `Makefile` with targets: `proto-gen`, `build`, `test`, `lint`, `dev-up`, `dev-down`, `migrate`
- [ ] Add `.github/workflows/ci.yml`: lint + test + build on every PR
- [ ] Configure `golangci-lint` with rules: `errcheck`, `govet`, `staticcheck`, `exhaustive`
- [ ] Add Python linting: `ruff` + `mypy` in CI
- [ ] Set up `pre-commit` hooks (lint, `go fmt`, `buf lint`)

### P0-02: Local Development Stack (docker-compose)
- [ ] CockroachDB single-node (dev mode)
- [ ] Redis Cluster (3-node minimal for local)
- [ ] Kafka + ZooKeeper/KRaft + Confluent Schema Registry + Kafka UI
- [ ] Jaeger all-in-one container
- [ ] Prometheus + Grafana with pre-loaded dashboards
- [ ] Kong Gateway + Konga admin UI
- [ ] Write `docker-compose.yml` with health checks on all services
- [ ] Write `docker-compose.override.yml` for hot-reload dev variants

### P0-03: Shared Protobuf Contracts
- [ ] Define `proto/common/money.proto` (Money message, currency handling)
- [ ] Define `proto/common/pagination.proto` (cursor-based pagination types)
- [ ] Define `proto/events/payment_events.proto` (all Kafka event schemas)
- [ ] Define `proto/events/ledger_events.proto`
- [ ] Generate Go and Python stubs via `buf generate`
- [ ] Publish generated stubs as an internal Go module and Python package
- [ ] Set up Confluent Schema Registry with Avro schemas for all Kafka topics

### P0-04: Shared Infrastructure Libraries (Go)
- [ ] `pkg/logger`: structured logging wrapper (slog-based) with trace_id injection
- [ ] `pkg/tracer`: OpenTelemetry setup and span helpers
- [ ] `pkg/metrics`: Prometheus metrics helpers (counters, histograms, standard labels)
- [ ] `pkg/grpcserver`: common gRPC server setup (TLS, interceptors, health check, reflection)
- [ ] `pkg/grpcclient`: common gRPC client setup (TLS, retry, circuit breaker, tracing)
- [ ] `pkg/errors`: structured error types with error codes (maps to gRPC status + HTTP status)
- [ ] `pkg/config`: Vault + env-based config loading

### P0-05: Database Migration Framework
- [ ] Choose and configure `golang-migrate` for CockroachDB
- [ ] Write migration `001_create_accounts.sql`
- [ ] Write migration `002_create_account_balances.sql`
- [ ] Write migration `003_create_payments.sql`
- [ ] Write migration `004_create_ledger_entries.sql`
- [ ] Write migration `005_create_outbox.sql`
- [ ] Write migration `006_create_audit_log.sql`
- [ ] Write migration `007_create_payment_limits.sql`
- [ ] Write migration `008_create_users.sql`
- [ ] `make migrate` runs all pending migrations against local DB
- [ ] Add migration CI check: migrations are applied cleanly from scratch

---

## Phase 1 — Core Payment Path (Happy Path Only)
*Goal: A payment can be initiated, debited, and credited end-to-end. No fraud, no external settlement yet.*

### P1-01: Account Service
- [ ] Implement gRPC server (`account.proto` service)
- [ ] `CreateAccount` — validate input, write to DB, emit `account.created` to Kafka
- [ ] `GetAccount` — read from DB (no cache yet)
- [ ] `GetBalance` — read from `account_balances` table
- [ ] Unit tests for all handlers (mock DB)
- [ ] Integration tests with real CockroachDB
- [ ] `/health` and `/ready` endpoints
- [ ] Prometheus metrics: request count, latency histogram per RPC method
- [ ] Dockerfile (distroless base)
- [ ] Helm chart with configurable replicas, resource requests/limits

### P1-02: Ledger Service — Core Write Path
- [ ] Implement gRPC server (`ledger.proto` service)
- [ ] `ReserveFunds` — BEGIN TX, write RESERVE entry, UPDATE account_balances (optimistic lock), write outbox row, COMMIT
- [ ] `SettlePayment` — BEGIN TX, write DEBIT + CREDIT entries, UPDATE balances for both accounts, write outbox row, COMMIT
- [ ] `ReleaseFunds` — release reserved amount back to available
- [ ] `GetBalance` — read from `account_balances` (fast path)
- [ ] `GetTransactionHistory` — paginated read from `ledger_entries`
- [ ] Optimistic concurrency retry logic (max 3 retries on version conflict)
- [ ] Outbox relay goroutine: polls `outbox` table, publishes to Kafka, marks published
- [ ] Unit tests: mock DB, verify double-entry correctness
- [ ] Integration tests: concurrent debit tests (verify no double-spend)
- [ ] Dockerfile + Helm chart

### P1-03: Idempotency Service
- [ ] Implement HTTP + gRPC service
- [ ] `CheckAndSet(key)` → returns `{new: true}` or `{new: false, cached_response: ...}`
- [ ] `SetResult(key, result)` → stores completed response against key
- [ ] Redis client with cluster-aware routing
- [ ] TTL management (24h)
- [ ] Handle `PROCESSING` state (request in-flight) → return 409
- [ ] Unit tests with Redis mock
- [ ] Integration tests with real Redis Cluster
- [ ] Dockerfile + Helm chart

### P1-04: Payment Orchestrator — Happy Path Saga
- [ ] Implement gRPC server (`payment.proto` service)
- [ ] `InitiatePayment` handler:
  - [ ] Parse + validate request
  - [ ] Call Idempotency Service (check/set)
  - [ ] Call Account Service (validate accounts active)
  - [ ] Call Ledger Service `ReserveFunds`
  - [ ] Call Ledger Service `SettlePayment`
  - [ ] Return `PaymentResponse{status: SETTLED}`
- [ ] Persist payment row to `payments` table at each state transition
- [ ] `GetPayment` handler (read from DB)
- [ ] Timeouts on each downstream call (configurable via env/Vault)
- [ ] Unit tests: mock all downstream services
- [ ] Integration tests: full happy path with local stack
- [ ] Dockerfile + Helm chart

### P1-05: API Gateway Configuration
- [ ] Kong route definitions: `POST /v1/payments`, `GET /v1/payments/:id`, `GET /v1/accounts/:id/balance`
- [ ] JWT validation plugin (RS256, public key from Vault)
- [ ] Rate-limiting plugin: 10,000 RPS per client (token bucket)
- [ ] Request ID injection plugin (sets `X-Trace-ID` header)
- [ ] CORS configuration
- [ ] Proxy routes to payment-orchestrator gRPC via Envoy transcoding
- [ ] Health check route (`GET /health`)
- [ ] Kong admin API locked to internal network only

### P1-06: End-to-End Integration Test Suite
- [ ] Test: create two accounts, initiate payment, verify balances updated correctly
- [ ] Test: replay same idempotency key → same response, balance unchanged
- [ ] Test: insufficient funds → correct error returned, no ledger entries written
- [ ] Test: double-entry invariant check after 1000 random payments
- [ ] Load test (k6 script): 1,000 TPS sustained for 60s on local stack → verify no errors

---

## Phase 2 — Fraud Detection & Risk
*Goal: Fraud rules run inline; risky transactions are blocked before touching the ledger.*

### P2-01: Fraud Rules Engine (Synchronous)
- [ ] Implement gRPC server (`fraud.proto`)
- [ ] `CheckTransaction` handler
- [ ] Rule: velocity check — count transactions in last 60s via Redis sliding window counter
- [ ] Rule: amount check — compare against account daily limit (Redis counter + payment_limits table)
- [ ] Rule: block-list check — `SISMEMBER fraud:blocklist:accounts {account_id}` in Redis
- [ ] Rule: first-seen country check (basic geographic anomaly detection)
- [ ] Return `ALLOW`, `BLOCK`, or `REVIEW` with risk flags
- [ ] Entire check must complete in < 20 ms (enforced in integration tests)
- [ ] Unit tests: each rule tested independently
- [ ] Integration tests: verify block-list and velocity rules trigger correctly
- [ ] Dockerfile + Helm chart

### P2-02: Wire Fraud Check into Orchestrator Saga
- [ ] Add `FraudCheck` step between `ValidateAccounts` and `ReserveFunds` in saga
- [ ] On `BLOCK` decision: write `payments.failed` event, return error to caller
- [ ] On `REVIEW` decision: persist to manual review queue (Postgres table), return `PENDING_REVIEW` status
- [ ] On timeout from fraud engine (> 20ms): fail-open (log warning, proceed) — configurable
- [ ] Update integration tests to cover fraud blocking scenarios

### P2-03: Fraud ML Pipeline (Asynchronous)
- [ ] Set up Apache Flink job: `services/fraud/ml-pipeline/flink_job.py`
- [ ] Consume `payments.authorized` Kafka topic
- [ ] Feature engineering: transaction velocity (7d/30d), amount statistics, merchant category mix
- [ ] Load XGBoost model from model registry (MLflow or S3 artifact)
- [ ] Write risk score back to `fraud.risk_scores` Kafka topic
- [ ] Update Redis risk cache: `fraud:risk:{account_id}`
- [ ] Model training pipeline: notebook + automated retraining script
- [ ] ML model versioning and A/B testing support
- [ ] Flink job Dockerfile + Kubernetes deployment
- [ ] Alerting: if model inference latency p99 > 500 ms → alert

### P2-04: Account Auto-Block on High Risk Score
- [ ] Consumer in Account Service listens to `fraud.risk_scores` topic
- [ ] If `score > 0.95` → set `accounts.status = FROZEN` + write audit log entry + emit alert
- [ ] Unblocking requires manual action via admin API
- [ ] Integration test: high-score event → account frozen → subsequent payment rejected

---

## Phase 3 — Notifications & Webhooks
*Goal: Merchants and users receive real-time notification of every payment state change.*

### P3-01: Notification Service
- [ ] Kafka consumer: subscribe to `payments.settled`, `payments.failed`, `payments.reversed`
- [ ] Webhook dispatcher:
  - [ ] POST to registered webhook URL with HMAC-SHA256 signed payload
  - [ ] 5 s delivery timeout
  - [ ] Retry scheduler: 30s → 2m → 10m → 1h → 4h → 24h (exponential back-off)
  - [ ] Track delivery state in Redis (`notifications:delivery:{id}`)
  - [ ] Dead-letter queue after 24h failure: write to `notifications.dlq` Kafka topic
- [ ] Webhook registration API: `POST /v1/webhooks`, `GET /v1/webhooks`, `DELETE /v1/webhooks/:id`
- [ ] HMAC verification docs + example receiver code in README
- [ ] Unit tests: mock HTTP targets, verify retry behavior
- [ ] Integration tests: verify webhook delivery with test server
- [ ] Dockerfile + Helm chart

### P3-02: Push / SMS / Email (Placeholder Adapters)
- [ ] Define `Dispatcher` interface: `Dispatch(notification Notification) error`
- [ ] WebhookDispatcher implementation (done in P3-01)
- [ ] EmailDispatcher stub (integrates with SendGrid / SES — requires external account)
- [ ] SMSDispatcher stub (integrates with Twilio — requires external account)
- [ ] PushDispatcher stub (integrates with FCM — requires external account)
- [ ] Wire all dispatchers into notification service (fan-out)

---

## Phase 4 — Reversals, Refunds & Full Saga Compensation
*Goal: Money can flow back. Every saga step has a tested compensating transaction.*

### P4-01: Reversal Flow
- [ ] `ReversePayment(payment_id)` in orchestrator
  - [ ] Validate: original payment exists and is SETTLED
  - [ ] Create new payment row of type `REVERSAL` with `reference_id = original_payment_id`
  - [ ] Ledger: write DEBIT on original recipient, CREDIT on original sender
  - [ ] Emit `payments.reversed` to Kafka
  - [ ] Update original payment status to `REVERSED`
- [ ] Idempotency on reversal requests
- [ ] Unit + integration tests

### P4-02: Partial and Full Refunds
- [ ] `RefundPayment(payment_id, amount)` — amount ≤ original amount
- [ ] Track cumulative refunded amount: cannot exceed original
- [ ] Create `REFUND` ledger entries
- [ ] Emit `payments.refunded` Kafka event
- [ ] Integration test: refund > original amount → rejected

### P4-03: Saga Compensation on Failure
- [ ] Wire compensating actions for every saga step failure
- [ ] If `SettlePayment` fails after `ReserveFunds` succeeded → call `ReleaseFunds`
- [ ] If `FraudCheck` fails → no reservation to release, emit `payments.declined`
- [ ] Orphaned reservation cleanup job: cron that finds RESERVE entries > 24h old with no matching SETTLE/RELEASE → auto-release
- [ ] Chaos test: kill ledger service mid-saga → verify compensation fires correctly

---

## Phase 5 — Settlement & Reconciliation
*Goal: Money actually moves through the banking network; internal records match external statements.*

### P5-01: Settlement Service
- [ ] Kafka consumer: `payments.settled` topic
- [ ] Batch payments by destination bank + rail + settlement window (e.g., ACH batch at 3 AM)
- [ ] ISO 20022 message formatter
- [ ] ACH adapter (NACHA file format): `services/settlement/internal/rails/ach.go`
- [ ] RTP adapter (FedNow / TCH): `services/settlement/internal/rails/rtp.go`
- [ ] SEPA Instant adapter stub: `services/settlement/internal/rails/sepa.go`
- [ ] SWIFT adapter stub: `services/settlement/internal/rails/swift.go`
- [ ] On confirmation from bank: emit `payments.externally_settled`
- [ ] On rejection from bank: emit `payments.settlement_failed` → trigger reconciliation investigation
- [ ] Integration tests with mock bank adapters
- [ ] Dockerfile + Helm chart

### P5-02: Streaming Reconciliation (Flink)
- [ ] Flink job: join `ledger.entries` stream with `payments.externally_settled` stream
- [ ] Detect mismatches within a 1-hour watermark window
- [ ] Emit `reconciliation.mismatch` event on any discrepancy
- [ ] Alert consumer: `reconciliation.mismatch` → PagerDuty alert

### P5-03: Batch Reconciliation (Spark)
- [ ] Daily Spark job: `services/reconciliation/batch/spark_daily_recon.py`
- [ ] Input: ledger_entries snapshot (Parquet on S3) + bank statement files (CSV/ISO 20022)
- [ ] Compute: unmatched payments (in ledger but not in statement, or vice versa)
- [ ] Output: reconciliation report to S3 + summary metrics to Prometheus pushgateway
- [ ] Double-entry invariant check: sum(DEBITs) == sum(CREDITs) across all accounts
- [ ] Scheduled via Kubernetes CronJob
- [ ] Alert if any unmatched items found

---

## Phase 6 — Production Hardening
*Goal: The system is ready to handle real traffic safely.*

### P6-01: Load Testing
- [ ] k6 load test: 100K TPS, 500K TPS, 1M TPS scenarios (scripts in `tests/load/`)
- [ ] Identify and eliminate bottlenecks (target: ≥ 1M TPS, p99 < 100ms)
- [ ] Shard sizing validation: confirm 256 shards sustain target load
- [ ] Kafka partition sizing validation
- [ ] Redis Cluster sizing validation
- [ ] Document achieved performance numbers

### P6-02: Chaos Engineering
- [ ] Set up Chaos Mesh on Kubernetes
- [ ] Scenario: kill random orchestrator pod mid-saga → verify compensation fires
- [ ] Scenario: partition ledger shard → verify other shards continue
- [ ] Scenario: Redis Cluster node failure → idempotency service degrades gracefully
- [ ] Scenario: Kafka broker down → verify outbox relay catches up on recovery
- [ ] Scenario: 3× traffic spike → verify autoscaling responds within 60 s
- [ ] Document results and runbooks for each failure mode

### P6-03: Security Hardening
- [ ] PCI-DSS scope audit: verify no raw PANs outside tokenization service
- [ ] mTLS enforced on all internal service-to-service calls (Istio policy)
- [ ] Network policies: service A cannot talk to service B unless explicitly allowed
- [ ] Secrets rotation: verify zero-downtime Vault secret rotation for DB creds
- [ ] Trivy image scanning integrated in CI — block deploys on HIGH/CRITICAL CVEs
- [ ] SAST scan (gosec for Go, bandit for Python)
- [ ] Penetration test checklist for API gateway (rate limiting, auth bypass, injection)

### P6-04: Observability Completeness
- [ ] SLO dashboards: payment success rate, p99 latency, Kafka consumer lag
- [ ] Pyrra SLO burn-rate alerts: 1h, 6h, 24h, 72h windows
- [ ] Payment funnel dashboard: initiated → authorized → settled → externally_settled
- [ ] Fraud block rate dashboard with false-positive tracking
- [ ] Runbooks written for every PagerDuty alert
- [ ] Distributed trace coverage verified: 100% of payment transactions traced

### P6-05: Disaster Recovery Drill
- [ ] Multi-region failover: promote DR region to primary, verify RTO < 5 min
- [ ] Data integrity check after failover: no missing transactions, no double-entries
- [ ] Failback procedure documented and tested
- [ ] RPO verification: zero committed transactions lost during AZ failure

### P6-06: Compliance & Documentation
- [ ] PCI-DSS self-assessment questionnaire (SAQ D) filled
- [ ] AML/KYC integration documented and tested with compliance team
- [ ] GDPR pseudonymization flow: `DELETE /v1/users/:id` pseudonymizes PII, preserves ledger rows
- [ ] Audit log export API: `GET /v1/audit?entity_id=...&from=...&to=...`
- [ ] API documentation: OpenAPI 3.1 spec auto-generated from proto definitions
- [ ] Operational runbook: deployment, rollback, DB migration, secret rotation procedures

---

## Phase 7 — Future Enhancements (Backlog)
*Not committed to a phase; prioritized based on product roadmap.*

- [ ] Multi-currency payments with live FX conversion (integrate with FX rate provider API)
- [ ] Virtual sub-account support (parent_id on accounts already modeled)
- [ ] Real-time balance streaming via WebSocket / SSE for merchant dashboards
- [ ] GraphQL API layer on top of gRPC for flexible client queries
- [ ] Card tokenization service (PCI-scope isolated)
- [ ] Merchant portal: self-service webhook registration, transaction search, dispute filing
- [ ] A/B testing framework for fraud model variants
- [ ] Geo-distributed active-active deployment (CRDT-free — use region-pinned accounts to avoid conflicts)
- [ ] BNPL credit facility integration
- [ ] ISO 20022 full compliance for cross-border payments

---

## Task Sizing Reference

| Phase | Estimated Team Size | Estimated Duration |
|-------|--------------------|--------------------|
| Phase 0 | 2 engineers | 1 week |
| Phase 1 | 4 engineers | 3 weeks |
| Phase 2 | 3 engineers | 2 weeks |
| Phase 3 | 2 engineers | 1 week |
| Phase 4 | 3 engineers | 2 weeks |
| Phase 5 | 3 engineers | 2 weeks |
| Phase 6 | Full team (6–8) | 3 weeks |
| **Total** | **6–8 engineers** | **~14 weeks (3.5 months)** |

These estimates assume engineers familiar with Go, distributed systems, and Kubernetes. Add 30–50% for a team learning any of the core technologies for the first time.
