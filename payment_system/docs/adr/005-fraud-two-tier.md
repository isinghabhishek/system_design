# ADR-005: Two-Tier Fraud Detection Architecture

**Status:** Accepted  
**Date:** 2025-01-01  
**Deciders:** Platform Architecture Team, Risk & Compliance Team

---

## Context

Fraud detection has two competing requirements:

1. **Speed**: the authorization decision must complete inline with the payment request, adding < 20 ms to the critical path
2. **Accuracy**: sophisticated ML models (gradient boosting, neural networks, graph analysis) take 50–500 ms to evaluate and require feature stores and large model artifacts

Running a full ML inference on the synchronous payment path at 1M TPS is architecturally infeasible:
- At 200 ms per ML inference, you'd need 200,000 concurrent ML workers to handle 1M TPS
- ML inference latency alone would push p99 authorization latency well above the 100 ms target
- ML models require feature computation over historical data that cannot be done in < 20 ms

The alternatives considered:
1. **No inline fraud check** — only async ML, block after the fact (unacceptable: money already moved)
2. **Full ML inline** — too slow, see above
3. **Rules only, no ML** — fast but misses subtle fraud patterns; false negative rate too high
4. **Two-tier hybrid** — fast rules synchronously, full ML asynchronously

---

## Decision

**We will use a two-tier fraud detection architecture:**
- **Tier 1 (synchronous, inline):** deterministic rules engine, < 20 ms, blocks clear fraud
- **Tier 2 (asynchronous, streaming):** ML-based scoring on Kafka/Flink, updates risk profiles that feed back into Tier 1

---

## Tier 1: Synchronous Rules Engine

### What it checks (in order, first match wins)
```
1. Block-list:        SISMEMBER fraud:blocklist:accounts {account_id}          ~0.1 ms
2. Block-list IP:     SISMEMBER fraud:blocklist:ips {client_ip}                 ~0.1 ms
3. Account status:    Is account ACTIVE? (from Redis balance cache)              ~0.5 ms
4. Velocity (count):  > N transactions in last 60s? (Redis counter)             ~0.5 ms
5. Velocity (amount): > X total amount in last 24h? (Redis counter)             ~0.5 ms
6. Single amount:     > per-account single-transaction limit? (payment_limits)  ~1.0 ms
7. ML risk score:     Latest cached score from Tier 2 > 0.8? (Redis hash)       ~0.5 ms
Total:                                                                           ~3–8 ms
```

All checks run against Redis — no database queries on the hot path. Rules are expressed as simple comparisons against counter values and set memberships. This is deterministic, fast, and easy to audit.

### Decision output
- `ALLOW` — proceed to ledger
- `BLOCK` — decline payment, write to block log, emit `payments.declined`
- `REVIEW` — allow but flag for manual review (risk team investigates, does not block payment)

### Why not a rules engine framework (Drools, etc.)?

The rules for this system are simple enough that a code-native implementation (a Go function with a chain of Redis calls) is faster, easier to test, and easier to deploy than a rules engine DSL. A rules engine introduces a separate runtime dependency and adds latency.

---

## Tier 2: Asynchronous ML Pipeline

### Architecture
```
Kafka: payments.authorized topic
    ↓
Flink streaming job (Python/Java)
    ├── Feature engineering:
    │     - Transaction velocity (1h, 7d, 30d windows)
    │     - Amount statistics (mean, std, percentile vs historical)
    │     - Merchant category patterns
    │     - Device + IP behavioral history
    │     - Time-of-day and day-of-week patterns
    │     - Network graph features (connected accounts)
    ↓
XGBoost model inference (0.0 – 1.0 risk score)
    ↓
Output: fraud.risk_scores Kafka topic
    ↓
Redis: UPDATE fraud:risk:{account_id} HSET score, scored_at, flags
    ↓
Tier 1 reads this score on next payment request (feedback loop)
```

### Why Flink?
- Stateful streaming: Flink operators can maintain per-account state (rolling windows, counters) in memory with exactly-once semantics
- Scale independently from the payment path
- Sub-second latency from payment to risk score update
- Native Kafka integration

### Why XGBoost (not a neural network)?
- Inference latency: XGBoost inference on tabular features is ~1–5 ms; neural nets on equivalent features take 20–100 ms
- Interpretability: gradient boosting models produce feature importances that the risk team can audit for regulatory compliance
- A neural sequence model (LSTM, Transformer) is used for the 5% of highest-risk cases where deep behavioral analysis is needed, and runs at lower priority on a separate worker pool

---

## Feedback Loop

The feedback loop between Tier 2 and Tier 1 is the key architectural innovation:
```
Tier 2 ML scores a transaction asynchronously
    → Updates fraud:risk:{account_id} in Redis with latest score + flags
Tier 1 reads this score on every subsequent payment request
    → Even though ML runs async, its signal influences the next synchronous check
```

This means ML insights (subtle pattern detection) continuously improve the accuracy of Tier 1 (fast, synchronous) decisions without increasing Tier 1 latency.

---

## Model Management

- Models versioned in MLflow Model Registry (or S3 + version manifest)
- A/B testing: 10% of traffic can be routed to a shadow model via feature flag
- Automated retraining: weekly retraining job on labeled fraud data
- Champion/challenger: new model serves 1% traffic in shadow mode before full rollout
- Feature drift monitoring: Flink job tracks feature distribution; alert if drift exceeds threshold
- Human-in-the-loop: disputed blocks are reviewed by the risk team and labeled; labels feed back into training data

---

## False Positive Rate Target

| Tier | Precision (% of blocks that are real fraud) | Recall (% of fraud caught) |
|------|---------------------------------------------|---------------------------|
| Tier 1 rules | 99%+ (very specific rules) | ~40–60% |
| Tier 2 ML (combined) | 85%+ | 90%+ |

We accept a 15% false positive rate on ML-based decisions because:
- High-scoring transactions go to REVIEW (not BLOCK) unless score > 0.95
- BLOCK is reserved for rule-based decisions and score > 0.95 (very high confidence)
- The risk team monitors false positive rates and updates thresholds weekly

---

## Consequences

- Fraud service is two separate deployments: `fraud-rules` (Go, gRPC) and `fraud-ml-pipeline` (Python, Flink)
- ML model must be loaded into Flink workers at startup; model update requires rolling restart of Flink workers
- Redis must contain a populated risk score for new accounts (default: 0.5 neutral) to avoid false positives on first payment
- Risk team has an admin API to add/remove block-list entries without a code deploy
- The 20 ms SLA for Tier 1 is enforced in integration tests; if Tier 1 exceeds 20 ms, the payment proceeds with a warning log (fail-open policy — configurable per risk appetite)
