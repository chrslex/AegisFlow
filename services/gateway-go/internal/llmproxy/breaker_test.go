package llmproxy

import (
	"context"
	"errors"
	"testing"
	"time"
)

var errBoom = errors.New("boom")

func fail(context.Context) error { return errBoom }
func ok(context.Context) error   { return nil }

func TestBreakerOpensAfterConsecutiveFailures(t *testing.T) {
	var transitions []State
	b := NewBreaker(5, 30*time.Second, func(_, to State) { transitions = append(transitions, to) })
	ctx := context.Background()

	for i := 0; i < 4; i++ {
		_ = b.Execute(ctx, fail)
	}
	if b.State() != StateClosed {
		t.Fatalf("state after 4 failures = %v, want closed", b.State())
	}
	// a success resets the consecutive counter
	_ = b.Execute(ctx, ok)
	for i := 0; i < 4; i++ {
		_ = b.Execute(ctx, fail)
	}
	if b.State() != StateClosed {
		t.Fatalf("state = %v, want closed (counter should have reset)", b.State())
	}
	_ = b.Execute(ctx, fail)
	if b.State() != StateOpen {
		t.Fatalf("state = %v, want open after 5 consecutive failures", b.State())
	}

	called := false
	err := b.Execute(ctx, func(context.Context) error { called = true; return nil })
	if !errors.Is(err, ErrBreakerOpen) || called {
		t.Fatalf("open breaker must short-circuit: err=%v called=%v", err, called)
	}
	if len(transitions) != 1 || transitions[0] != StateOpen {
		t.Fatalf("transitions = %v", transitions)
	}
}

func TestBreakerHalfOpenProbe(t *testing.T) {
	now := time.Unix(0, 0)
	b := NewBreaker(2, 30*time.Second, nil)
	b.now = func() time.Time { return now }
	ctx := context.Background()

	_ = b.Execute(ctx, fail)
	_ = b.Execute(ctx, fail)
	if b.State() != StateOpen {
		t.Fatal("want open")
	}

	now = now.Add(29 * time.Second)
	if err := b.Execute(ctx, ok); !errors.Is(err, ErrBreakerOpen) {
		t.Fatalf("want ErrBreakerOpen before cool-down, got %v", err)
	}

	now = now.Add(2 * time.Second)
	// failed probe re-opens and restarts the cool-down
	if err := b.Execute(ctx, fail); !errors.Is(err, errBoom) {
		t.Fatalf("probe should execute, got %v", err)
	}
	if b.State() != StateOpen {
		t.Fatalf("state = %v, want open after failed probe", b.State())
	}
	if err := b.Execute(ctx, ok); !errors.Is(err, ErrBreakerOpen) {
		t.Fatalf("want open right after failed probe, got %v", err)
	}

	now = now.Add(31 * time.Second)
	if err := b.Execute(ctx, ok); err != nil {
		t.Fatalf("probe: %v", err)
	}
	if b.State() != StateClosed {
		t.Fatalf("state = %v, want closed after successful probe", b.State())
	}
}

func TestBreakerAllowsOnlyOneProbe(t *testing.T) {
	now := time.Unix(0, 0)
	b := NewBreaker(1, time.Second, nil)
	b.now = func() time.Time { return now }
	ctx := context.Background()

	_ = b.Execute(ctx, fail)
	now = now.Add(2 * time.Second)

	err := b.Execute(ctx, func(ctx context.Context) error {
		if b.State() != StateHalfOpen {
			t.Errorf("state during probe = %v", b.State())
		}
		if err := b.Execute(ctx, ok); !errors.Is(err, ErrBreakerOpen) {
			t.Errorf("concurrent call during probe should be rejected, got %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestBreakerIgnoresCallerCancellation(t *testing.T) {
	b := NewBreaker(1, time.Second, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = b.Execute(ctx, func(ctx context.Context) error { return ctx.Err() })
	if b.State() != StateClosed {
		t.Fatalf("caller cancellation must not trip the breaker, state = %v", b.State())
	}
}
