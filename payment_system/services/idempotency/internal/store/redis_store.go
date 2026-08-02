package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	keyPrefix = "idempotency:"
	ttl       = 24 * time.Hour

	statusProcessing = "PROCESSING"
	statusCompleted  = "COMPLETED"
)

var (
	ErrKeyInFlight = errors.New("request with this idempotency key is already in progress")
	ErrKeyExists   = errors.New("idempotency key already used")
)

// StoredResult is what gets cached for a completed request.
type StoredResult struct {
	Status       string          `json:"status"`
	PaymentID    string          `json:"payment_id,omitempty"`
	ResponseCode int             `json:"response_code"`
	ResponseBody json.RawMessage `json:"response_body,omitempty"`
	CreatedAt    time.Time       `json:"created_at"`
}

// RedisStore implements idempotency key check-and-set using Redis SETNX.
// This is the atomic primitive that prevents duplicate payment processing.
type RedisStore struct {
	client redis.UniversalClient
}

func NewRedisStore(client redis.UniversalClient) *RedisStore {
	return &RedisStore{client: client}
}

// CheckAndSet atomically checks if a key exists and sets it to PROCESSING if new.
//
// Returns:
//   - (nil, nil)        — key is new; caller should process the request
//   - (*StoredResult, nil) — key exists with a completed result; return cached response
//   - (nil, ErrKeyInFlight) — key exists but request is still PROCESSING; return 409
//   - (nil, err)        — Redis error
func (s *RedisStore) CheckAndSet(ctx context.Context, key string) (*StoredResult, error) {
	redisKey := keyPrefix + key

	// Atomic SETNX: sets key to "PROCESSING" only if it does not exist
	// Returns true if key was newly set, false if it already existed
	set, err := s.client.SetNX(ctx, redisKey, statusProcessing, ttl).Result()
	if err != nil {
		return nil, fmt.Errorf("redis SETNX: %w", err)
	}

	if set {
		// Key was new — caller should process this request
		return nil, nil
	}

	// Key already exists — read the current value
	val, err := s.client.Get(ctx, redisKey).Result()
	if err == redis.Nil {
		// Race condition: key expired between SETNX and GET — treat as new
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("redis GET: %w", err)
	}

	if val == statusProcessing {
		return nil, ErrKeyInFlight
	}

	// Parse and return the cached result
	var result StoredResult
	if err := json.Unmarshal([]byte(val), &result); err != nil {
		return nil, fmt.Errorf("unmarshal cached result: %w", err)
	}

	return &result, nil
}

// SetResult stores the completed result for a key.
// Must be called after CheckAndSet returned (nil, nil) and the request has been processed.
// Uses KEEPTTL to preserve the original 24h TTL.
func (s *RedisStore) SetResult(ctx context.Context, key string, result *StoredResult) error {
	redisKey := keyPrefix + key

	result.Status = statusCompleted
	if result.CreatedAt.IsZero() {
		result.CreatedAt = time.Now()
	}

	data, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("marshal result: %w", err)
	}

	// KEEPTTL: preserve the TTL set by the initial SETNX
	if err := s.client.Set(ctx, redisKey, string(data), redis.KeepTTL).Err(); err != nil {
		return fmt.Errorf("redis SET result: %w", err)
	}

	return nil
}

// Delete removes an idempotency key (used for testing or administrative cleanup only).
func (s *RedisStore) Delete(ctx context.Context, key string) error {
	return s.client.Del(ctx, keyPrefix+key).Err()
}
