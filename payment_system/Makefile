.PHONY: proto-gen build test lint dev-up dev-down migrate smoke-test services-up help

# ── Configuration ──────────────────────────────────────────────────────────────
SERVICES := payment-orchestrator ledger account idempotency notification settlement
FRAUD_GO := fraud/rules-engine

# ── Help ───────────────────────────────────────────────────────────────────────
help:
	@echo ""
	@echo "Real-Time Payment System — Make targets"
	@echo "─────────────────────────────────────────"
	@echo "  make dev-up        Start all local dependencies (Kafka, Redis, CockroachDB, etc.)"
	@echo "  make dev-down      Stop and remove local containers"
	@echo "  make migrate       Run all pending DB migrations"
	@echo "  make proto-gen     Regenerate Go/Python stubs from .proto files"
	@echo "  make build         Build all Go service binaries"
	@echo "  make test          Run unit tests across all services"
	@echo "  make lint          Run golangci-lint + buf lint"
	@echo "  make smoke-test    Run smoke tests against the local stack"
	@echo "  make services-up   Build and start all services in docker-compose"
	@echo ""

# ── Local dev stack ────────────────────────────────────────────────────────────
dev-up:
	docker compose up -d cockroachdb redis-node-1 redis-node-2 redis-node-3 \
	    kafka zookeeper schema-registry kafka-ui \
	    jaeger prometheus grafana kong
	@echo "Waiting for services to be healthy..."
	@sleep 10
	@echo "Stack is up. Run 'make migrate' next."

dev-down:
	docker compose down -v

# ── Database migrations ────────────────────────────────────────────────────────
migrate:
	@echo "Running migrations..."
	docker compose run --rm migrate \
	    -path /migrations \
	    -database "cockroach://root@cockroachdb:26257/payments?sslmode=disable" \
	    up
	@echo "Migrations complete."

migrate-down:
	docker compose run --rm migrate \
	    -path /migrations \
	    -database "cockroach://root@cockroachdb:26257/payments?sslmode=disable" \
	    down 1

# ── Protobuf generation ────────────────────────────────────────────────────────
proto-gen:
	@echo "Generating protobuf stubs..."
	buf generate
	@echo "Proto generation complete."

proto-lint:
	buf lint

# ── Build ──────────────────────────────────────────────────────────────────────
build:
	@for svc in $(SERVICES); do \
	    echo "Building $$svc..."; \
	    cd services/$$svc && go build ./cmd/server/... && cd ../..; \
	done
	@echo "Building fraud rules engine..."
	cd services/$(FRAUD_GO) && go build ./cmd/server/... && cd ../..
	@echo "All services built."

# ── Test ───────────────────────────────────────────────────────────────────────
test:
	@for svc in $(SERVICES); do \
	    echo "Testing $$svc..."; \
	    cd services/$$svc && go test ./... -count=1 -race && cd ../..; \
	done
	cd services/$(FRAUD_GO) && go test ./... -count=1 -race && cd ../..

test-coverage:
	@for svc in $(SERVICES); do \
	    cd services/$$svc && go test ./... -coverprofile=coverage.out && \
	    go tool cover -html=coverage.out -o coverage.html && cd ../..; \
	done

test-integration:
	@echo "Running integration tests (requires dev stack running)..."
	go test ./tests/integration/... -tags=integration -v -count=1

# ── Lint ───────────────────────────────────────────────────────────────────────
lint:
	@for svc in $(SERVICES) $(FRAUD_GO); do \
	    echo "Linting $$svc..."; \
	    cd services/$$svc && golangci-lint run ./... && cd ../..; \
	done
	buf lint

# ── Services (via docker-compose) ─────────────────────────────────────────────
services-up: build
	docker compose up -d payment-orchestrator ledger account idempotency \
	    fraud-rules notification settlement

# ── Smoke tests ───────────────────────────────────────────────────────────────
smoke-test:
	@echo "Running smoke tests..."
	go run ./tests/smoke/main.go

# ── Utilities ─────────────────────────────────────────────────────────────────
fmt:
	@for svc in $(SERVICES) $(FRAUD_GO); do \
	    cd services/$$svc && gofmt -w . && cd ../..; \
	done

tidy:
	@for svc in $(SERVICES) $(FRAUD_GO); do \
	    cd services/$$svc && go mod tidy && cd ../..; \
	done
	go work sync

docker-build:
	@for svc in $(SERVICES); do \
	    echo "Building Docker image for $$svc..."; \
	    docker build -t payments/$$svc:local ./services/$$svc; \
	done
