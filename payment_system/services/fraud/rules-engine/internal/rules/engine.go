package rules

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// Decision is the output of the rules engine.
type Decision string

const (
	DecisionAllow  Decision = "ALLOW"
	DecisionBlock  Decision = "BLOCK"
	DecisionReview Decision = "REVIEW"
)

// CheckRequest is the input to the fraud rules engine.
type CheckRequest struct {
	PaymentID       string
	SourceAccountID string
	DestAccountID   string
	Amount          float64
	Currency        string
	ClientIP        string
	DeviceFingerprint string
}

// CheckResult is the output from the rules engine.
type CheckResult struct {
	Decision  Decision
	RiskScore float32
	Flags     []string
	Reason    string
	LatencyMs int64
}

// Engine runs synchronous fraud rules against Redis-stored counters and sets.
// All checks must complete in < 20 ms total — this runs on the payment hot path.
type Engine struct {
	redis  redis.UniversalClient
	logger *zap.Logger
	limits *LimitConfig
}

// LimitConfig holds configurable thresholds. In production these come from Vault/config.
type LimitConfig struct {
	MaxTransactionsPerMinute int
	MaxAmountPer24Hours      float64
	MaxSingleTransactionUSD  float64
	MLBlockThreshold         float32 // ML risk score above which to block
	MLReviewThreshold        float32 // ML risk score above which to flag for review
}

func DefaultLimitConfig() *LimitConfig {
	return &LimitConfig{
		MaxTransactionsPerMinute: 20,
		MaxAmountPer24Hours:      50_000.0,
		MaxSingleTransactionUSD:  10_000.0,
		MLBlockThreshold:         0.95,
		MLReviewThreshold:        0.70,
	}
}

func NewEngine(redisClient redis.UniversalClient, logger *zap.Logger, limits *LimitConfig) *Engine {
	return &Engine{redis: redisClient, logger: logger, limits: limits}
}

// Check runs all rules in sequence and returns the first blocking decision.
// Rules are ordered cheapest-first (pure Redis lookups before computed checks).
func (e *Engine) Check(ctx context.Context, req *CheckRequest) (*CheckResult, error) {
	start := time.Now()
	result := &CheckResult{Decision: DecisionAllow}

	// ── Rule 1: Account block-list ────────────────────────────────────────
	blocked, err := e.redis.SIsMember(ctx, "fraud:blocklist:accounts", req.SourceAccountID).Result()
	if err != nil {
		e.logger.Warn("block-list check failed, failing open", zap.Error(err))
	} else if blocked {
		result.Decision = DecisionBlock
		result.Flags = append(result.Flags, "ACCOUNT_BLOCKLISTED")
		result.Reason = "source account is on the fraud block-list"
		result.LatencyMs = time.Since(start).Milliseconds()
		return result, nil
	}

	// ── Rule 2: IP block-list ─────────────────────────────────────────────
	if req.ClientIP != "" {
		ipBlocked, err := e.redis.SIsMember(ctx, "fraud:blocklist:ips", req.ClientIP).Result()
		if err != nil {
			e.logger.Warn("IP block-list check failed, failing open", zap.Error(err))
		} else if ipBlocked {
			result.Decision = DecisionBlock
			result.Flags = append(result.Flags, "IP_BLOCKLISTED")
			result.Reason = "client IP is on the fraud block-list"
			result.LatencyMs = time.Since(start).Milliseconds()
			return result, nil
		}
	}

	// ── Rule 3: Single transaction amount limit ───────────────────────────
	if req.Amount > e.limits.MaxSingleTransactionUSD {
		result.Flags = append(result.Flags, "AMOUNT_EXCEEDS_SINGLE_LIMIT")
		result.Decision = DecisionBlock
		result.Reason = fmt.Sprintf("transaction amount %.2f exceeds single transaction limit %.2f",
			req.Amount, e.limits.MaxSingleTransactionUSD)
		result.LatencyMs = time.Since(start).Milliseconds()
		return result, nil
	}

	// ── Rule 4: Velocity — transaction count in last 60s ─────────────────
	velocityKey := velocityCountKey(req.SourceAccountID)
	countStr, err := e.incrementVelocityCounter(ctx, velocityKey, 60*time.Second)
	if err != nil {
		e.logger.Warn("velocity count check failed, failing open", zap.Error(err))
	} else {
		count, _ := strconv.Atoi(countStr)
		if count > e.limits.MaxTransactionsPerMinute {
			result.Flags = append(result.Flags, "VELOCITY_COUNT_HIGH")
			result.Decision = DecisionBlock
			result.Reason = fmt.Sprintf("too many transactions: %d in last 60s (limit: %d)",
				count, e.limits.MaxTransactionsPerMinute)
			result.LatencyMs = time.Since(start).Milliseconds()
			return result, nil
		}
	}

	// ── Rule 5: Velocity — total amount in last 24h ───────────────────────
	amountKey := velocityAmountKey(req.SourceAccountID)
	totalAmountStr, err := e.redis.Get(ctx, amountKey).Result()
	if err != nil && err != redis.Nil {
		e.logger.Warn("velocity amount check failed, failing open", zap.Error(err))
	} else if err == nil {
		totalAmount, _ := strconv.ParseFloat(totalAmountStr, 64)
		if totalAmount+req.Amount > e.limits.MaxAmountPer24Hours {
			result.Flags = append(result.Flags, "VELOCITY_AMOUNT_24H_HIGH")
			result.Decision = DecisionBlock
			result.Reason = fmt.Sprintf("daily amount limit exceeded: %.2f + %.2f > %.2f",
				totalAmount, req.Amount, e.limits.MaxAmountPer24Hours)
			result.LatencyMs = time.Since(start).Milliseconds()
			return result, nil
		}
	}

	// ── Rule 6: ML risk score feedback ───────────────────────────────────
	// Read the latest async ML score from cache (updated by the Flink ML pipeline)
	mlScoreStr, err := e.redis.HGet(ctx, mlRiskKey(req.SourceAccountID), "score").Result()
	if err == nil {
		score64, _ := strconv.ParseFloat(mlScoreStr, 32)
		mlScore := float32(score64)
		result.RiskScore = mlScore

		if mlScore >= e.limits.MLBlockThreshold {
			result.Flags = append(result.Flags, "ML_SCORE_HIGH")
			result.Decision = DecisionBlock
			result.Reason = fmt.Sprintf("ML risk score %.4f exceeds block threshold %.4f", mlScore, e.limits.MLBlockThreshold)
			result.LatencyMs = time.Since(start).Milliseconds()
			return result, nil
		}
		if mlScore >= e.limits.MLReviewThreshold {
			result.Flags = append(result.Flags, "ML_SCORE_ELEVATED")
			result.Decision = DecisionReview
		}
	}

	// After all rules pass: update the 24h amount counter
	e.updateAmountCounter(ctx, amountKey, req.Amount)

	result.LatencyMs = time.Since(start).Milliseconds()
	return result, nil
}

// incrementVelocityCounter atomically increments a sliding-window counter.
// Uses a Lua script to INCR + EXPIREAT in one round-trip.
func (e *Engine) incrementVelocityCounter(ctx context.Context, key string, window time.Duration) (string, error) {
	luaScript := `
local count = redis.call("INCR", KEYS[1])
if count == 1 then
  redis.call("EXPIRE", KEYS[1], ARGV[1])
end
return tostring(count)
`
	result, err := e.redis.Eval(ctx, luaScript, []string{key}, int(window.Seconds())).Result()
	if err != nil {
		return "0", err
	}
	return fmt.Sprintf("%v", result), nil
}

// updateAmountCounter updates the rolling 24h amount total for an account.
// Best-effort: failures are logged but do not block the transaction.
func (e *Engine) updateAmountCounter(ctx context.Context, key string, amount float64) {
	luaScript := `
local current = redis.call("GET", KEYS[1])
local newVal
if current == false then
  newVal = ARGV[1]
  redis.call("SET", KEYS[1], newVal, "EX", 86400)
else
  newVal = tostring(tonumber(current) + tonumber(ARGV[1]))
  redis.call("SET", KEYS[1], newVal, "KEEPTTL")
end
return newVal
`
	if err := e.redis.Eval(ctx, luaScript, []string{key}, fmt.Sprintf("%.6f", amount)).Err(); err != nil {
		e.logger.Warn("failed to update amount counter", zap.Error(err))
	}
}

func velocityCountKey(accountID string) string {
	// Bucket by current minute so TTL cleanup is clean
	bucket := time.Now().Unix() / 60
	return fmt.Sprintf("fraud:velocity:count:%s:%d", accountID, bucket)
}

func velocityAmountKey(accountID string) string {
	return fmt.Sprintf("fraud:velocity:amount_24h:%s", accountID)
}

func mlRiskKey(accountID string) string {
	return fmt.Sprintf("fraud:risk:%s", accountID)
}
