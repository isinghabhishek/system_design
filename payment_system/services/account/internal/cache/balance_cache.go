package cache

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

const (
	balanceCacheTTL = 30 * time.Second
	cacheKeyPrefix  = "balance:"
)

// CachedBalance holds a denormalized view of account balances for fast reads.
type CachedBalance struct {
	AccountID        string
	AvailableBalance string
	ReservedBalance  string
	Currency         string
	Version          int64
	UpdatedAt        time.Time
}

// BalanceCache provides sub-millisecond balance reads from Redis.
// The Ledger Service writes to this cache on every balance update.
// This cache is NEVER the source of truth — always fall back to the DB on miss.
type BalanceCache struct {
	client redis.UniversalClient
	logger *zap.Logger
}

func NewBalanceCache(client redis.UniversalClient, logger *zap.Logger) *BalanceCache {
	return &BalanceCache{client: client, logger: logger}
}

// Get returns the cached balance for an account. Returns (nil, nil) on cache miss.
func (c *BalanceCache) Get(ctx context.Context, accountID string) (*CachedBalance, error) {
	key := cacheKeyPrefix + accountID

	fields, err := c.client.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, fmt.Errorf("redis HGETALL: %w", err)
	}
	if len(fields) == 0 {
		return nil, nil // cache miss
	}

	version, _ := strconv.ParseInt(fields["version"], 10, 64)
	updatedAtUnix, _ := strconv.ParseInt(fields["updated_at"], 10, 64)

	return &CachedBalance{
		AccountID:        accountID,
		AvailableBalance: fields["available"],
		ReservedBalance:  fields["reserved"],
		Currency:         fields["currency"],
		Version:          version,
		UpdatedAt:        time.Unix(updatedAtUnix, 0),
	}, nil
}

// Set writes or updates the cached balance. Called by the Ledger Service after every balance update.
func (c *BalanceCache) Set(ctx context.Context, balance *CachedBalance) error {
	key := cacheKeyPrefix + balance.AccountID

	pipe := c.client.Pipeline()
	pipe.HSet(ctx, key,
		"available",   balance.AvailableBalance,
		"reserved",    balance.ReservedBalance,
		"currency",    balance.Currency,
		"version",     strconv.FormatInt(balance.Version, 10),
		"updated_at",  strconv.FormatInt(balance.UpdatedAt.Unix(), 10),
	)
	pipe.Expire(ctx, key, balanceCacheTTL)

	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redis pipeline for balance cache: %w", err)
	}

	return nil
}

// Invalidate removes the cached balance for an account.
// Called when a balance update cannot be propagated (e.g., Redis unavailable during write).
func (c *BalanceCache) Invalidate(ctx context.Context, accountID string) error {
	if err := c.client.Del(ctx, cacheKeyPrefix+accountID).Err(); err != nil {
		c.logger.Warn("failed to invalidate balance cache",
			zap.String("account_id", accountID),
			zap.Error(err),
		)
		return err
	}
	return nil
}
