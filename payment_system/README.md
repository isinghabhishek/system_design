# Real-Time Payment System

A production-grade payment processing platform handling **1M+ transactions per second** with sub-100ms authorization latency.

## Quick Start

```bash
# 1. Start all local infrastructure
make dev-up

# 2. Run database migrations
make migrate

# 3. Build and start all services
make services-up

# 4. Run smoke tests
make smoke-test
```

## Documentation

| Document | Description |
|----------|-------------|
| [requirements.md](requirements.md) | Functional + non-functional requirements |
| [system-design.md](system-design.md) | Full architecture with component deep dives |
| [data-models.md](data-models.md) | DB schema, Redis structures, Kafka/proto schemas |
| [project.md](project.md) | Tech stack, repo structure, dev setup |
| [tasks.md](tasks.md) | Phased implementation task breakdown |
| [docs/adr/](docs/adr/) | Architecture Decision Records |

## Architecture in 30 seconds

```
Client → API Gateway (Kong) → Payment Orchestrator
                                  ├── Idempotency Service (Redis SETNX)
                                  ├── Account Service (Redis cache + CockroachDB)
                                  ├── Fraud Rules Engine (Redis counters, < 20ms)
                                  └── Ledger Service (CockroachDB, double-entry)
                                           └── Outbox Relay → Kafka
                                                                ├── Notification Service
                                                                ├── Settlement Service
                                                                ├── Fraud ML Pipeline (Flink)
                                                                └── Reconciliation (Spark)
```

## Local Service Ports

| Service | Port |
|---------|------|
| API Gateway | 8000 |
| CockroachDB UI | 8080 |
| Schema Registry | 8081 |
| Kafka UI | 8090 |
| Jaeger UI | 16686 |
| Grafana | 3000 |
| Prometheus | 9090 |

## Key Design Decisions

- **Saga pattern** over 2PC — scales across 256 DB shards (see [ADR-001](docs/adr/001-saga-vs-2pc.md))
- **CockroachDB** for the ledger — distributed SQL with serializable ACID (see [ADR-002](docs/adr/002-cockroachdb-ledger.md))
- **Kafka** as event backbone — decouples services, enables replay (see [ADR-003](docs/adr/003-kafka-event-backbone.md))
- **Redis** for idempotency + caches — sub-ms SETNX prevents duplicate payments (see [ADR-004](docs/adr/004-redis-idempotency.md))
- **Two-tier fraud** — sync rules (< 20ms) + async ML pipeline (see [ADR-005](docs/adr/005-fraud-two-tier.md))
