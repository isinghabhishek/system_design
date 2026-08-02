# Project Overview — Real-Time Payment System

## What We're Building

A production-grade, cloud-native payment processing platform capable of handling **1 million+ transactions per second** with sub-100ms authorization latency. This is a backend platform — not a consumer product — that other products (mobile apps, merchant dashboards, partner APIs) build on top of.

Think: the engine behind a Stripe, Adyen, or a central bank's real-time payment rail.

---

## Tech Stack

### Languages & Runtimes
| Layer | Language | Rationale |
|-------|----------|-----------|
| Payment Orchestrator, Ledger, Account, Fraud services | **Go 1.22+** | Low GC pause, goroutine concurrency model ideal for high-throughput gRPC servers |
| Fraud ML pipeline | **Python 3.12** | Ecosystem for ML (scikit-learn, XGBoost, PyTorch) |
| Reconciliation / Settlement batch | **Python 3.12 + Apache Spark** | PySpark for large-scale batch joins |
| API Gateway config & infrastructure | **TypeScript** | Pulumi IaC, scripting |

### Data Stores
| Store | Technology | Use |
|-------|-----------|-----|
| Ledger (source of truth) | **CockroachDB** (or YugabyteDB) | Distributed SQL, hash-sharded by account_id, serializable ACID |
| Idempotency keys | **Redis Cluster 7.x** | Atomic SETNX, 24h TTL |
| Hot balance cache | **Redis Cluster 7.x** | Sub-ms balance reads |
| Fraud velocity counters | **Redis Cluster 7.x** | Sliding window counters, block-lists |
| Feature store (fraud ML) | **Redis + PostgreSQL** | Hot features in Redis, historical in PG |
| Audit log (immutable) | **Apache Parquet on S3/GCS** | WORM-style, queryable via Athena/BigQuery |
| Config & secrets | **HashiCorp Vault** | Dynamic secrets, TLS cert rotation |

### Messaging & Streaming
| Component | Technology |
|-----------|-----------|
| Event backbone | **Apache Kafka** (MSK or Confluent Cloud) |
| Schema registry | **Confluent Schema Registry** (Avro schemas) |
| Stream processing | **Apache Flink 1.19** (fraud ML, streaming reconciliation) |
| Batch processing | **Apache Spark 3.5** (daily reconciliation) |

### Infrastructure & Platform
| Component | Technology |
|-----------|-----------|
| Container orchestration | **Kubernetes** (EKS / GKE) |
| Service mesh | **Istio** (mTLS, traffic management, circuit breaking) |
| API Gateway | **Kong Gateway** + **Envoy** sidecar |
| Infrastructure as Code | **Pulumi** (TypeScript) |
| Container registry | **ECR / Artifact Registry** |
| Secret management | **HashiCorp Vault** + **AWS Secrets Manager** |
| Key management | **AWS KMS** / **Google Cloud KMS** |

### Observability
| Component | Technology |
|-----------|-----------|
| Distributed tracing | **OpenTelemetry** + **Jaeger** |
| Metrics | **Prometheus** + **Grafana** |
| Logging | **Loki** + **Grafana** (or OpenSearch) |
| Alerting | **Grafana Alertmanager** → **PagerDuty** |
| SLO tracking | **Pyrra** |

### CI/CD
| Component | Technology |
|-----------|-----------|
| Source control | **Git** (GitHub / GitLab) |
| CI pipeline | **GitHub Actions** / **GitLab CI** |
| Artifact builds | **Docker** (distroless base images) |
| GitOps deploy | **ArgoCD** |
| Progressive delivery | **Argo Rollouts** (canary, blue-green) |

---

## Repository Structure

This is a **monorepo** using Go workspaces + Python sub-packages. Each service is independently deployable.

```
payment_system/
│
├── docs/                          # Architecture docs
│   ├── requirements.md
│   ├── system-design.md
│   ├── data-models.md
│   ├── project.md                 ← this file
│   ├── tasks.md
│   └── adr/                       # Architecture Decision Records
│       ├── 001-saga-vs-2pc.md
│       ├── 002-cockroachdb-ledger.md
│       ├── 003-kafka-event-backbone.md
│       ├── 004-redis-idempotency.md
│       └── 005-fraud-two-tier.md
│
├── services/
│   ├── api-gateway/               # Kong/Envoy config + custom plugins
│   │   ├── kong/
│   │   │   ├── kong.yml
│   │   │   └── plugins/
│   │   └── envoy/
│   │       └── envoy.yaml
│   │
│   ├── idempotency/               # Go service
│   │   ├── cmd/server/main.go
│   │   ├── internal/
│   │   │   ├── handler/
│   │   │   ├── store/             # Redis client
│   │   │   └── model/
│   │   ├── Dockerfile
│   │   └── go.mod
│   │
│   ├── payment-orchestrator/      # Go service — saga coordinator
│   │   ├── cmd/server/main.go
│   │   ├── internal/
│   │   │   ├── saga/              # Saga state machine
│   │   │   ├── handler/           # gRPC handlers
│   │   │   ├── client/            # gRPC clients for downstream services
│   │   │   └── model/
│   │   ├── proto/
│   │   │   └── payment.proto
│   │   ├── Dockerfile
│   │   └── go.mod
│   │
│   ├── ledger/                    # Go service — double-entry ledger
│   │   ├── cmd/server/main.go
│   │   ├── internal/
│   │   │   ├── handler/
│   │   │   ├── repository/        # CockroachDB queries
│   │   │   ├── outbox/            # Outbox relay
│   │   │   └── model/
│   │   ├── migrations/
│   │   │   ├── 001_create_ledger_entries.sql
│   │   │   ├── 002_create_account_balances.sql
│   │   │   └── 003_create_outbox.sql
│   │   ├── proto/
│   │   │   └── ledger.proto
│   │   ├── Dockerfile
│   │   └── go.mod
│   │
│   ├── account/                   # Go service — account management
│   │   ├── cmd/server/main.go
│   │   ├── internal/
│   │   │   ├── handler/
│   │   │   ├── repository/
│   │   │   ├── cache/             # Redis balance cache
│   │   │   └── model/
│   │   ├── migrations/
│   │   ├── proto/
│   │   │   └── account.proto
│   │   ├── Dockerfile
│   │   └── go.mod
│   │
│   ├── fraud/                     # Go service (sync rules) + Python (ML)
│   │   ├── rules-engine/          # Go: sync inline check
│   │   │   ├── cmd/server/main.go
│   │   │   ├── internal/
│   │   │   │   ├── rules/
│   │   │   │   └── store/         # Redis counters
│   │   │   ├── proto/
│   │   │   └── go.mod
│   │   └── ml-pipeline/           # Python: Flink streaming ML
│   │       ├── pipeline/
│   │       │   ├── feature_engineering.py
│   │       │   ├── model_inference.py
│   │       │   └── flink_job.py
│   │       ├── models/
│   │       │   └── risk_model.pkl  # trained model artifact
│   │       ├── training/
│   │       └── requirements.txt
│   │
│   ├── notification/              # Go service
│   │   ├── cmd/server/main.go
│   │   ├── internal/
│   │   │   ├── consumer/          # Kafka consumer
│   │   │   ├── dispatcher/        # webhook, push, SMS, email dispatchers
│   │   │   └── retry/             # retry scheduler
│   │   ├── Dockerfile
│   │   └── go.mod
│   │
│   ├── settlement/                # Go service
│   │   ├── cmd/server/main.go
│   │   ├── internal/
│   │   │   ├── consumer/
│   │   │   ├── batcher/
│   │   │   └── rails/             # ACH, RTP, SEPA, SWIFT adapters
│   │   ├── Dockerfile
│   │   └── go.mod
│   │
│   └── reconciliation/            # Python + Spark
│       ├── streaming/
│       │   └── flink_recon_job.py
│       ├── batch/
│       │   └── spark_daily_recon.py
│       └── requirements.txt
│
├── proto/                         # Shared protobuf definitions
│   ├── common/
│   │   ├── money.proto
│   │   └── pagination.proto
│   └── events/
│       ├── payment_events.proto
│       └── ledger_events.proto
│
├── infra/                         # Pulumi IaC
│   ├── pulumi/
│   │   ├── Pulumi.yaml
│   │   ├── src/
│   │   │   ├── kubernetes/
│   │   │   ├── kafka/
│   │   │   ├── cockroachdb/
│   │   │   ├── redis/
│   │   │   └── networking/
│   │   └── package.json
│   └── helm/                      # Helm charts per service
│       ├── payment-orchestrator/
│       ├── ledger/
│       ├── account/
│       └── ...
│
├── k8s/                           # Kubernetes manifests (ArgoCD manages these)
│   ├── base/
│   │   ├── namespace.yaml
│   │   └── network-policies.yaml
│   └── overlays/
│       ├── staging/
│       └── production/
│
├── .github/
│   └── workflows/
│       ├── ci.yml                 # lint, test, build on PR
│       ├── release.yml            # tag → build → push image → ArgoCD sync
│       └── security-scan.yml      # Trivy image scanning + SAST
│
├── go.work                        # Go workspace linking all Go modules
├── docker-compose.yml             # Local development stack
├── Makefile                       # Common dev commands
└── README.md
```

---

## Local Development Setup

### Prerequisites
- Docker Desktop (with Kubernetes enabled, or use k3d)
- Go 1.22+
- Python 3.12+
- kubectl, helm
- `buf` (protobuf compiler)

### Spin up the full local stack
```bash
# Start all dependencies (Kafka, Redis, CockroachDB, Jaeger)
make dev-up

# Run all DB migrations
make migrate

# Start all services
make services-up

# Run smoke tests
make smoke-test

# Tear down
make dev-down
```

### docker-compose services (local)
| Service | Port |
|---------|------|
| API Gateway (Kong) | 8000 |
| Payment Orchestrator (gRPC) | 9001 |
| Ledger Service (gRPC) | 9002 |
| Account Service (gRPC) | 9003 |
| Fraud Rules Engine (gRPC) | 9004 |
| Notification Service | 9005 |
| CockroachDB UI | 8080 |
| Kafka UI | 8090 |
| Redis Insight | 8001 |
| Jaeger UI | 16686 |
| Grafana | 3000 |
| Prometheus | 9090 |

---

## Deployment Environments

| Environment | Purpose | Notes |
|-------------|---------|-------|
| `local` | Developer iteration | docker-compose, no TLS, mock external rails |
| `dev` | Integration testing | Kubernetes, real Kafka, mocked bank adapters |
| `staging` | Pre-production | Full stack, production topology, synthetic traffic |
| `production` | Live | Multi-region, full observability, real bank connections |

---

## Key Principles for Contributors

1. **Correctness over performance** — if you have to choose, pick the one that doesn't lose money.
2. **Every external call has a timeout** — no request waits indefinitely; this prevents cascading failures.
3. **All mutations carry an idempotency key** — design every write endpoint to be safely retried.
4. **No secrets in code or env vars** — all secrets come from Vault at runtime.
5. **Structured logs only** — `log.Info("payment settled", "payment_id", id, "amount", amt)` not `fmt.Sprintf`.
6. **Every service exports `/health`, `/ready`, and `/metrics`** — required for Kubernetes and Prometheus.
7. **Proto-first API design** — define the `.proto` contract before writing the implementation.
