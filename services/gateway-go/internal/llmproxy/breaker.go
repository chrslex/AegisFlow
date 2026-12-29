package llmproxy

import (
	"context"
	"errors"
	"sync"
	"time"
)

type State int

// Values match the aegis_circuit_breaker_state gauge contract.
const (
	StateClosed   State = 0
	StateHalfOpen State = 1
	StateOpen     State = 2
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateHalfOpen:
		return "half-open"
	default:
		return "open"
	}
}

var ErrBreakerOpen = errors.New("circuit breaker is open")

// Breaker opens after `threshold` consecutive failures, rejects calls for
// `openFor`, then lets a single probe through (half-open). A successful probe
// closes the breaker; a failed one re-opens it.
type Breaker struct {
	threshold int
	openFor   time.Duration
	onChange  func(from, to State)
	now       func() time.Time

	mu       sync.Mutex
	state    State
	failures int
	openedAt time.Time
	probing  bool
}

func NewBreaker(threshold int, openFor time.Duration, onChange func(from, to State)) *Breaker {
	return &Breaker{threshold: threshold, openFor: openFor, onChange: onChange, now: time.Now}
}

func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Execute runs fn unless the breaker is open. Errors caused by the caller's
// own context being cancelled are not counted against the provider.
func (b *Breaker) Execute(ctx context.Context, fn func(ctx context.Context) error) error {
	probe, err := b.before()
	if err != nil {
		return err
	}
	err = fn(ctx)
	b.after(probe, err, err != nil && ctx.Err() != nil)
	return err
}

func (b *Breaker) before() (probe bool, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateOpen:
		if b.now().Sub(b.openedAt) < b.openFor {
			return false, ErrBreakerOpen
		}
		b.setState(StateHalfOpen)
		b.probing = true
		return true, nil
	case StateHalfOpen:
		if b.probing {
			return false, ErrBreakerOpen
		}
		b.probing = true
		return true, nil
	default:
		return false, nil
	}
}

func (b *Breaker) after(probe bool, err error, neutral bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if probe {
		b.probing = false
		switch {
		case neutral:
		case err == nil:
			b.failures = 0
			b.setState(StateClosed)
		default:
			b.trip()
		}
		return
	}

	// Calls admitted while closed may finish after the state changed; ignore them.
	if b.state != StateClosed || neutral {
		return
	}
	if err == nil {
		b.failures = 0
		return
	}
	b.failures++
	if b.failures >= b.threshold {
		b.trip()
	}
}

func (b *Breaker) trip() {
	b.openedAt = b.now()
	b.setState(StateOpen)
}

func (b *Breaker) setState(to State) {
	from := b.state
	if from == to {
		return
	}
	b.state = to
	if b.onChange != nil {
		b.onChange(from, to)
	}
}
