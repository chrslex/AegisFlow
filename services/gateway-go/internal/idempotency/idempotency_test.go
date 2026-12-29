package idempotency

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newStore(t *testing.T) (*Store, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	return New(c, time.Hour, 30*time.Second), mr
}

func TestLifecycle(t *testing.T) {
	s, mr := newStore(t)
	ctx := context.Background()

	if st, _, err := s.Begin(ctx, "k1"); err != nil || st != Acquired {
		t.Fatalf("first begin: %v %v", st, err)
	}
	if ttl := mr.TTL(redisKey("k1")); ttl <= 0 || ttl > 30*time.Second {
		t.Fatalf("processing ttl = %v", ttl)
	}
	if st, _, _ := s.Begin(ctx, "k1"); st != InProgress {
		t.Fatalf("concurrent begin = %v, want InProgress", st)
	}

	if err := s.Complete(ctx, "k1", "wf-1"); err != nil {
		t.Fatal(err)
	}
	st, id, err := s.Begin(ctx, "k1")
	if err != nil || st != Completed || id != "wf-1" {
		t.Fatalf("replay: %v %q %v", st, id, err)
	}
	if ttl := mr.TTL(redisKey("k1")); ttl < 59*time.Minute {
		t.Fatalf("completed ttl = %v", ttl)
	}
}

func TestReleaseAllowsRetry(t *testing.T) {
	s, _ := newStore(t)
	ctx := context.Background()

	_, _, _ = s.Begin(ctx, "k")
	if err := s.Release(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if st, _, _ := s.Begin(ctx, "k"); st != Acquired {
		t.Fatalf("after release = %v, want Acquired", st)
	}
}

func TestReleaseNeverErasesCompletedResult(t *testing.T) {
	s, _ := newStore(t)
	ctx := context.Background()

	_, _, _ = s.Begin(ctx, "k")
	_ = s.Complete(ctx, "k", "wf-9")
	if err := s.Release(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if st, id, _ := s.Begin(ctx, "k"); st != Completed || id != "wf-9" {
		t.Fatalf("completed result lost: %v %q", st, id)
	}
}

func TestProcessingLockExpires(t *testing.T) {
	s, mr := newStore(t)
	ctx := context.Background()

	_, _, _ = s.Begin(ctx, "k")
	mr.FastForward(31 * time.Second)
	if st, _, _ := s.Begin(ctx, "k"); st != Acquired {
		t.Fatalf("after processing ttl = %v, want Acquired", st)
	}
}

func TestOnlyOneConcurrentAcquirer(t *testing.T) {
	s, _ := newStore(t)
	ctx := context.Background()

	results := make(chan State, 50)
	for i := 0; i < 50; i++ {
		go func() {
			st, _, _ := s.Begin(ctx, "race")
			results <- st
		}()
	}
	acquired := 0
	for i := 0; i < 50; i++ {
		if <-results == Acquired {
			acquired++
		}
	}
	if acquired != 1 {
		t.Fatalf("acquired = %d, want 1", acquired)
	}
}
