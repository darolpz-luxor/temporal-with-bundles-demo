package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const redisBundleTTL = 24 * time.Hour

type RedisBundleStore struct {
	client *redis.Client
}

func NewRedisBundleStore(client *redis.Client) BundleStore {
	return &RedisBundleStore{client: client}
}

func (s *RedisBundleStore) Store(ctx context.Context, key string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("marshaling bundle: %w", err)
	}

	if err := s.client.Set(ctx, key, data, redisBundleTTL).Err(); err != nil {
		return fmt.Errorf("storing bundle in redis: %w", err)
	}

	return nil
}

func (s *RedisBundleStore) Load(ctx context.Context, key string, out any) error {
	data, err := s.client.Get(ctx, key).Bytes()
	if err != nil {
		return fmt.Errorf("loading bundle from redis: %w", err)
	}

	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("unmarshaling bundle: %w", err)
	}

	return nil
}
