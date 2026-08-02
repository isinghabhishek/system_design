package config

import (
	"fmt"
	"os"
	"time"
)

// Config holds all runtime configuration for the payment orchestrator.
// Values are loaded from environment variables (injected by Kubernetes / Vault).
type Config struct {
	GRPCPort    string
	MetricsPort string

	// Downstream service addresses
	LedgerAddr      string
	AccountAddr     string
	FraudAddr       string
	IdempotencyAddr string

	// Database
	DBDSN string

	// Telemetry
	OTELEndpoint string

	// Saga timeouts
	AccountLookupTimeout  time.Duration
	FraudCheckTimeout     time.Duration
	LedgerReserveTimeout  time.Duration
	LedgerSettleTimeout   time.Duration

	// Saga retry
	MaxRetries     int
	RetryBaseDelay time.Duration
}

func Load() (*Config, error) {
	cfg := &Config{
		GRPCPort:    getEnvOrDefault("GRPC_PORT", "9001"),
		MetricsPort: getEnvOrDefault("METRICS_PORT", "9101"),

		LedgerAddr:      mustGetEnv("LEDGER_ADDR"),
		AccountAddr:     mustGetEnv("ACCOUNT_ADDR"),
		FraudAddr:       mustGetEnv("FRAUD_ADDR"),
		IdempotencyAddr: mustGetEnv("IDEMPOTENCY_ADDR"),

		DBDSN: mustGetEnv("DB_DSN"),

		OTELEndpoint: getEnvOrDefault("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317"),

		AccountLookupTimeout: 5 * time.Millisecond,
		FraudCheckTimeout:    20 * time.Millisecond,
		LedgerReserveTimeout: 30 * time.Millisecond,
		LedgerSettleTimeout:  50 * time.Millisecond,

		MaxRetries:     3,
		RetryBaseDelay: 10 * time.Millisecond,
	}
	return cfg, nil
}

func mustGetEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		panic(fmt.Sprintf("required environment variable %q is not set", key))
	}
	return v
}

func getEnvOrDefault(key, defaultVal string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultVal
}
