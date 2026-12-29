package llmproxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/aegisflow/gateway-go/internal/metrics"
)

type Options struct {
	Primary          Provider
	Fallback         Provider
	Cache            Cache
	Metrics          *metrics.Metrics
	Logger           *slog.Logger
	Timeout          time.Duration
	BreakerThreshold int
	BreakerOpenFor   time.Duration
}

type Service struct {
	primary  Provider
	fallback Provider
	cache    Cache
	breaker  *Breaker
	m        *metrics.Metrics
	log      *slog.Logger
	timeout  time.Duration
	sf       singleflight.Group
}

type generated struct {
	output json.RawMessage
	model  string
}

func NewService(o Options) *Service {
	s := &Service{
		primary:  o.Primary,
		fallback: o.Fallback,
		cache:    o.Cache,
		m:        o.Metrics,
		log:      o.Logger,
		timeout:  o.Timeout,
	}
	gauge := o.Metrics.BreakerState.WithLabelValues(o.Primary.Name())
	gauge.Set(float64(StateClosed))
	s.breaker = NewBreaker(o.BreakerThreshold, o.BreakerOpenFor, func(from, to State) {
		gauge.Set(float64(to))
		o.Logger.Warn("circuit breaker state change", "provider", o.Primary.Name(), "from", from.String(), "to", to.String())
	})
	return s
}

func (s *Service) BreakerState() State { return s.breaker.State() }

func (s *Service) Chat(ctx context.Context, req ChatRequest) (*ChatResponse, error) {
	start := time.Now()
	respond := func(hit bool, model string, out json.RawMessage) *ChatResponse {
		return &ChatResponse{CacheHit: hit, ModelUsed: model, LatencyMS: time.Since(start).Milliseconds(), Output: out}
	}

	hash := promptHash(req.Prompt)
	var embedding []float32

	if !req.BypassCache {
		emb, err := s.embed(ctx, req.Prompt)
		switch {
		case err == nil:
			embedding = emb
			entry, lerr := s.cache.Lookup(ctx, emb)
			if lerr != nil {
				s.log.Warn("semantic cache lookup failed", "error", lerr)
			} else if entry != nil {
				s.m.CacheHits.Inc()
				return respond(true, entry.Model, entry.Output), nil
			}
		case ctx.Err() != nil:
			return nil, ctx.Err()
		default:
			// Embeddings from another provider live in a different vector space,
			// so without a primary embedding we skip the cache entirely.
			s.log.Warn("embedding unavailable; skipping semantic cache", "error", err)
		}
		s.m.CacheMisses.Inc()
	}

	if req.BypassCache {
		g, err := s.generate(ctx, req.Prompt, hash, nil)
		if err != nil {
			return nil, err
		}
		return respond(false, g.model, g.output), nil
	}

	// Concurrent identical prompts share one upstream call. The shared call is
	// detached from any single caller's cancellation.
	ch := s.sf.DoChan(hash, func() (any, error) {
		return s.generate(context.WithoutCancel(ctx), req.Prompt, hash, embedding)
	})
	select {
	case r := <-ch:
		if r.Err != nil {
			return nil, r.Err
		}
		g := r.Val.(*generated)
		return respond(false, g.model, g.output), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *Service) embed(ctx context.Context, text string) ([]float32, error) {
	var emb []float32
	err := s.breaker.Execute(ctx, func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		e, err := s.primary.Embed(ctx, text)
		if err != nil {
			return err
		}
		if len(e) != EmbeddingDim {
			return fmt.Errorf("embedding has %d dimensions, want %d", len(e), EmbeddingDim)
		}
		emb = e
		return nil
	})
	return emb, err
}

func (s *Service) generate(ctx context.Context, prompt, hash string, embedding []float32) (*generated, error) {
	comp, fromPrimary, err := s.complete(ctx, prompt)
	if err != nil {
		return nil, err
	}
	out, err := json.Marshal(comp.Output)
	if err != nil {
		return nil, err
	}

	// Only primary-provider answers are cached; a fallback answer must not be
	// served as a "hit" once the primary recovers.
	if fromPrimary && embedding != nil {
		s.cache.Store(NewCacheEntry{
			PromptHash:  hash,
			PromptText:  prompt,
			Embedding:   embedding,
			Output:      out,
			Model:       comp.Model,
			TokensSaved: comp.TokensUsed,
		})
	}
	return &generated{output: out, model: comp.Model}, nil
}

func (s *Service) complete(ctx context.Context, prompt string) (comp *Completion, fromPrimary bool, err error) {
	perr := s.breaker.Execute(ctx, func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		c, err := s.primary.Complete(ctx, prompt)
		if err != nil {
			return err
		}
		comp = c
		return nil
	})
	if perr == nil {
		return comp, true, nil
	}
	if ctx.Err() != nil {
		return nil, false, ctx.Err()
	}

	s.log.Warn("primary provider failed; using fallback",
		"primary", s.primary.Name(), "fallback", s.fallback.Name(),
		"breaker_open", errors.Is(perr, ErrBreakerOpen), "error", perr)

	fctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	comp, ferr := s.fallback.Complete(fctx, prompt)
	if ferr != nil {
		return nil, false, fmt.Errorf("%w: primary: %v; fallback: %v", ErrUpstream, perr, ferr)
	}
	return comp, false, nil
}

func promptHash(prompt string) string {
	sum := sha256.Sum256([]byte(prompt))
	return hex.EncodeToString(sum[:])
}
