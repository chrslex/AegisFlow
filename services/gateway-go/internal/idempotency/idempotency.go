package idempotency

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type State int

const (
	// Acquired means the caller owns the key and must call Complete or Release.
	Acquired State = iota
	// InProgress means another request holding the same key has not finished.
	InProgress
	// Completed means a previous request finished; WorkflowID is set.
	Completed
)

const processingValue = "PROCESSING"

// releaseScript deletes the lock only while it still holds the PROCESSING marker,
// so an expired lock can never erase a result written by a later request.
var releaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0`)

type Client interface {
	redis.Cmdable
	redis.Scripter
}

type Store struct {
	client        Client
	ttl           time.Duration
	processingTTL time.Duration
}

func New(client Client, ttl, processingTTL time.Duration) *Store {
	return &Store{client: client, ttl: ttl, processingTTL: processingTTL}
}

func redisKey(key string) string { return "aegis:idem:" + key }

// Begin claims the key with SET NX EX. Redis is a fast path and concurrency
// guard only; the database unique constraint remains the source of truth, so
// callers should proceed to the database when Begin returns an error.
func (s *Store) Begin(ctx context.Context, key string) (State, string, error) {
	k := redisKey(key)
	for attempt := 0; attempt < 2; attempt++ {
		ok, err := s.client.SetNX(ctx, k, processingValue, s.processingTTL).Result()
		if err != nil {
			return 0, "", fmt.Errorf("idempotency set nx: %w", err)
		}
		if ok {
			return Acquired, "", nil
		}

		val, err := s.client.Get(ctx, k).Result()
		if errors.Is(err, redis.Nil) {
			continue // expired between SETNX and GET
		}
		if err != nil {
			return 0, "", fmt.Errorf("idempotency get: %w", err)
		}
		if val == processingValue {
			return InProgress, "", nil
		}
		return Completed, val, nil
	}
	return InProgress, "", nil
}

func (s *Store) Complete(ctx context.Context, key, workflowID string) error {
	if err := s.client.Set(ctx, redisKey(key), workflowID, s.ttl).Err(); err != nil {
		return fmt.Errorf("idempotency complete: %w", err)
	}
	return nil
}

func (s *Store) Release(ctx context.Context, key string) error {
	if err := releaseScript.Run(ctx, s.client, []string{redisKey(key)}, processingValue).Err(); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("idempotency release: %w", err)
	}
	return nil
}
