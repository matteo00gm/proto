package storage

import (
	"context"
	"errors"
	"fmt"
	"strconv"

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
	if err := r.client.Incr(ctx, deviceID).Err(); err != nil {
		return fmt.Errorf("redis incr failed: %w", err)
	}
	return nil
}

func (r *RedisStore) Close() error {
	return r.client.Close()
}

// GetCount fetches the total processed events for a device.
func (r *RedisStore) GetCount(ctx context.Context, deviceID string) (int64, error) {
	val, err := r.client.Get(ctx, deviceID).Int64()
	if err != nil {
		// If key doesn't exist, return 0 instead of an error
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		return 0, fmt.Errorf("redis get failed: %w", err)
	}
	return val, nil
}

func (r *RedisStore) GetAllCounts(ctx context.Context) (map[string]int64, error) {
	results := make(map[string]int64)
	var cursor uint64
	var keys []string
	var err error

	// Scan for keys starting with "worker-"
	match := "worker-*"

	for {
		keys, cursor, err = r.client.Scan(ctx, cursor, match, 100).Result()
		if err != nil {
			return nil, fmt.Errorf("redis scan failed: %w", err)
		}

		if len(keys) > 0 {
			values, err := r.client.MGet(ctx, keys...).Result()
			if err != nil {
				return nil, fmt.Errorf("redis mget failed: %w", err)
			}

			for i, key := range keys {
				valStr, ok := values[i].(string)
				if !ok {
					continue
				}
				count, _ := strconv.ParseInt(valStr, 10, 64)

				results[key] = count
			}
		}

		if cursor == 0 {
			break
		}
	}

	return results, nil
}
