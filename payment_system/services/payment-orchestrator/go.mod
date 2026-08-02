module github.com/payments/payment-orchestrator

go 1.22

require (
	github.com/grpc-ecosystem/go-grpc-middleware/v2 v2.1.0
	github.com/prometheus/client_golang v1.19.0
	go.opentelemetry.io/otel v1.24.0
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc v1.24.0
	go.opentelemetry.io/otel/sdk v1.24.0
	go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc v0.49.0
	google.golang.org/grpc v1.63.0
	google.golang.org/protobuf v1.33.0
	github.com/jackc/pgx/v5 v5.5.5
	go.uber.org/zap v1.27.0
	github.com/google/uuid v1.6.0
)
