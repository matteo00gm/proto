package storage

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

type RedisStore struct {
	client *redis.Client
}

func NewRedisStore(addr string) (*RedisStore, error) {
	client := redis.NewClient(&redis.Options{
		Addr: addr,
	})

	// Test the connection
	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to redis: %w", err)
	}

	return &RedisStore{client: client}, nil
}

// Call Redis INCR (atomic) this is thread safe
func (r *RedisStore) Incr(ctx context.Context, deviceID string) error {
	// Counts are divided by device ID
	key := fmt.Sprintf("count:%s", deviceID)

	if err := r.client.Incr(ctx, key).Err(); err != nil {
		return fmt.Errorf("redis incr failed: %w", err)
	}
	return nil
}

func (r *RedisStore) Close() error {
	return r.client.Close()
}

func (r *RedisStore) GetStats(ctx context.Context) (map[string]int64, error) {
	// in a massive production DB with millions of keys, use 'Scan' instead of 'Keys'.
	// For this project size, 'Keys' is faster and perfectly safe.
	keys, err := r.client.Keys(ctx, "count:*").Result()
	if err != nil {
		return nil, err
	}

	stats := make(map[string]int64)

	// Fetch values for all found keys
	// Pipeline optimization: Send all GET commands in one network batch
	pipe := r.client.Pipeline()
	cmdMap := make(map[string]*redis.StringCmd)

	for _, key := range keys {
		cmdMap[key] = pipe.Get(ctx, key)
	}

	// Execute the batch
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}

	// Unpack results
	for key, cmd := range cmdMap {
		val, err := cmd.Int64()
		if err == nil {
			stats[key] = val
		}
	}

	return stats, nil
}
