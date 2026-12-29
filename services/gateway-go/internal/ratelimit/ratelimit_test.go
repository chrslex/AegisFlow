package ratelimit

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestLimiter(t *testing.T, cfg Config) (*Limiter, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	mr.SetTime(time.Unix(1_700_000_000, 0))
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return New(client, cfg), mr
}

func TestRPMExhaustionAndRefill(t *testing.T) {
	l, mr := newTestLimiter(t, Config{RPM: 60, TPM: 1_000_000})
	ctx := context.Background()

	for i := 0; i < 60; i++ {
		d, err := l.Allow(ctx, "tenant-a", 10)
		if err != nil || !d.Allowed {
			t.Fatalf("request %d: want allowed, got %+v err=%v", i, d, err)
		}
	}
	d, err := l.Allow(ctx, "tenant-a", 10)
	if err != nil {
		t.Fatal(err)
	}
	if d.Allowed || d.Reason != ReasonRPM {
		t.Fatalf("want rpm rejection, got %+v", d)
	}
	if d.RetryAfter <= 0 || d.RetryAfter > 1100*time.Millisecond {
		t.Fatalf("unexpected retry-after %v (refill is 1 token/s)", d.RetryAfter)
	}

	mr.SetTime(time.Unix(1_700_000_002, 0))
	for i := 0; i < 2; i++ {
		if d, _ := l.Allow(ctx, "tenant-a", 10); !d.Allowed {
			t.Fatalf("after refill request %d: want allowed, got %+v", i, d)
		}
	}
	if d, _ := l.Allow(ctx, "tenant-a", 10); d.Allowed {
		t.Fatalf("want rejection after consuming refilled tokens, got %+v", d)
	}
}

func TestTPMRejectionDoesNotDebitRequestBucket(t *testing.T) {
	l, _ := newTestLimiter(t, Config{RPM: 3, TPM: 1000})
	ctx := context.Background()

	if d, _ := l.Allow(ctx, "t", 900); !d.Allowed {
		t.Fatalf("first request should pass: %+v", d)
	}
	for i := 0; i < 5; i++ {
		d, err := l.Allow(ctx, "t", 500)
		if err != nil {
			t.Fatal(err)
		}
		if d.Allowed || d.Reason != ReasonTPM {
			t.Fatalf("want tpm rejection, got %+v", d)
		}
	}
	// Two request tokens must remain despite the rejected attempts.
	for i := 0; i < 2; i++ {
		if d, _ := l.Allow(ctx, "t", 10); !d.Allowed {
			t.Fatalf("small request %d should pass: %+v", i, d)
		}
	}
	if d, _ := l.Allow(ctx, "t", 10); d.Allowed || d.Reason != ReasonRPM {
		t.Fatalf("want rpm rejection, got %+v", d)
	}
}

func TestRequestLargerThanCapacity(t *testing.T) {
	l, _ := newTestLimiter(t, Config{RPM: 10, TPM: 100})
	d, err := l.Allow(context.Background(), "t", 101)
	if err != nil {
		t.Fatal(err)
	}
	if d.Allowed || d.Reason != ReasonRequestLarge {
		t.Fatalf("want request_too_large, got %+v", d)
	}
}

func TestTenantIsolation(t *testing.T) {
	l, _ := newTestLimiter(t, Config{RPM: 1, TPM: 1000})
	ctx := context.Background()
	if d, _ := l.Allow(ctx, "a", 1); !d.Allowed {
		t.Fatal("a first should pass")
	}
	if d, _ := l.Allow(ctx, "a", 1); d.Allowed {
		t.Fatal("a second should be rejected")
	}
	if d, _ := l.Allow(ctx, "b", 1); !d.Allowed {
		t.Fatal("b should be unaffected by a")
	}
}

func TestConcurrentAllowIsAtomic(t *testing.T) {
	const capacity = 50
	l, _ := newTestLimiter(t, Config{RPM: capacity, TPM: 1_000_000})

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d, err := l.Allow(context.Background(), "shared", 1)
			if err != nil {
				t.Error(err)
				return
			}
			if d.Allowed {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := allowed.Load(); got != capacity {
		t.Fatalf("allowed %d requests, want exactly %d", got, capacity)
	}
}
