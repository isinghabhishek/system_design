# ADR-001: Saga Pattern over Two-Phase Commit for Distributed Transactions

**Status:** Accepted  
**Date:** 2025-01-01  
**Deciders:** Platform Architecture Team

---

## Context

A payment involves multiple independent services — Account Service, Fraud Engine, and Ledger Service — each with their own database. We need to coordinate a transaction across these services such that either all steps succeed or the system rolls back to a consistent state.

The two classic approaches are:

1. **Two-Phase Commit (2PC)** — a coordinator locks all participants, gets prepare confirmations, then commits or aborts atomically.
2. **Saga pattern** — a sequence of local transactions, each publishing an event. If a step fails, compensating transactions undo previous steps.

---

## Decision

**We will use the Saga pattern with choreography-based coordination via Kafka events for cross-service coordination, and orchestration (via the Payment Orchestrator) for the core payment saga steps.**

---

## Reasons

### Why not 2PC?

**Scalability ceiling.** 2PC requires a distributed lock held across all participants for the duration of the transaction. At 1M TPS with 256 ledger shards, this creates:
- Lock contention proportional to transaction volume
- Coordinator becomes a single point of failure and a throughput bottleneck
- Any participant that is slow or temporarily unavailable blocks the entire transaction

**Latency.** 2PC requires two network round-trips to all participants before committing. At the p99 latency target of 100 ms, we cannot afford the coordination overhead.

**Tight coupling.** 2PC requires all participants to implement the XA protocol. Adding a new service or changing an existing one requires all participants to coordinate the protocol change.

**Battle-tested rejection.** All major payment platforms (Stripe, Adyen, Visa) use saga or similar eventually-consistent coordination patterns — not 2PC — for the same reasons.

### Why Saga?

- **Independent scaling**: each service can scale without coordinating with others
- **Fault isolation**: a slow fraud engine does not block ledger writes
- **Explicit failure handling**: compensation logic forces engineers to think about rollback scenarios upfront, making the failure modes visible rather than hidden in 2PC coordinator logic
- **Works with any database**: services can use different data stores without needing XA support

### Tradeoffs accepted

- **Not atomically consistent**: there is a window between saga steps where partial state is visible (e.g., funds reserved but not yet settled). We mitigate this by:
  - Making intermediate states (FUNDS_RESERVED) valid business states with a defined timeout
  - Not exposing intermediate states to external clients
- **Compensation complexity**: each step must define a compensating action. We manage this by requiring every saga step to declare its compensation in code and testing compensations explicitly.
- **Eventual consistency on non-critical paths**: notifications and analytics are async. This is acceptable and expected.

---

## Consequences

- Payment Orchestrator owns the saga definition and step sequencing
- Every saga step must have a corresponding compensating transaction defined before the step is implemented
- The `payments` table acts as the saga log; any pod can resume a saga by reading current payment status
- Compensating transactions must be idempotent (they may be retried)
- Integration tests must cover failure-at-each-step scenarios to validate compensation logic
