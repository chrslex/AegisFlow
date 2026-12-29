package llmproxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/aegisflow/gateway-go/internal/metrics"
)

type memCache struct {
	mu        sync.Mutex
	entries   []NewCacheEntry
	threshold float64
}

func (c *memCache) Lookup(_ context.Context, emb []float32) (*CacheEntry, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var best *CacheEntry
	for _, e := range c.entries {
		var dot float64
		for i := range emb {
			dot += float64(emb[i]) * float64(e.Embedding[i])
		}
		if dot >= c.threshold && (best == nil || dot > best.Similarity) {
			best = &CacheEntry{Output: e.Output, Model: e.Model, TokensSaved: e.TokensSaved, Similarity: dot}
		}
	}
	return best, nil
}

func (c *memCache) Store(e NewCacheEntry) {
	c.mu.Lock()
	c.entries = append(c.entries, e)
	c.mu.Unlock()
}

func (c *memCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

type stubProvider struct {
	name      string
	embedFn   func(ctx context.Context, text string) ([]float32, error)
	completes atomic.Int64
	completeF func(ctx context.Context, prompt string) (*Completion, error)
}

func (p *stubProvider) Name() string { return p.name }
func (p *stubProvider) Embed(ctx context.Context, text string) ([]float32, error) {
	return p.embedFn(ctx, text)
}
func (p *stubProvider) Complete(ctx context.Context, prompt string) (*Completion, error) {
	p.completes.Add(1)
	return p.completeF(ctx, prompt)
}

func newTestService(primary, fallback Provider, cache Cache) (*Service, *metrics.Metrics) {
	m := metrics.New()
	return NewService(Options{
		Primary:          primary,
		Fallback:         fallback,
		Cache:            cache,
		Metrics:          m,
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
		Timeout:          time.Second,
		BreakerThreshold: 5,
		BreakerOpenFor:   30 * time.Second,
	}), m
}

func TestSemanticCacheHitAfterMiss(t *testing.T) {
	mock := NewMock(0, 0)
	cache := &memCache{threshold: 0.92}
	svc, m := newTestService(mock, NewMock(0, 0), cache)
	ctx := context.Background()

	prompt := "Evaluate AML risk for corridor SG_ID. Amount: 45000 SGD. Notes: urgent invoice split into partial payment offshore consulting"
	first, err := svc.Chat(ctx, ChatRequest{TenantID: "t", Prompt: prompt})
	if err != nil {
		t.Fatal(err)
	}
	if first.CacheHit {
		t.Fatal("first request must miss")
	}
	if cache.len() != 1 {
		t.Fatalf("cache entries = %d, want 1", cache.len())
	}

	// Near-duplicate prompt (one extra word) should be served from the cache.
	second, err := svc.Chat(ctx, ChatRequest{TenantID: "t", Prompt: prompt + " please"})
	if err != nil {
		t.Fatal(err)
	}
	if !second.CacheHit {
		t.Fatal("near-duplicate prompt should hit the semantic cache")
	}
	if string(second.Output) != string(first.Output) {
		t.Fatalf("cached output differs:\n%s\n%s", second.Output, first.Output)
	}

	unrelated, err := svc.Chat(ctx, ChatRequest{TenantID: "t", Prompt: "completely different request about weather forecasts for tomorrow"})
	if err != nil {
		t.Fatal(err)
	}
	if unrelated.CacheHit {
		t.Fatal("unrelated prompt must miss")
	}

	if got := testutil.ToFloat64(m.CacheHits); got != 1 {
		t.Fatalf("hits metric = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.CacheMisses); got != 2 {
		t.Fatalf("misses metric = %v, want 2", got)
	}
}

func TestBypassCacheSkipsLookupAndStore(t *testing.T) {
	cache := &memCache{threshold: 0.92}
	svc, m := newTestService(NewMock(0, 0), NewMock(0, 0), cache)

	for i := 0; i < 2; i++ {
		resp, err := svc.Chat(context.Background(), ChatRequest{TenantID: "t", Prompt: "same prompt", BypassCache: true})
		if err != nil || resp.CacheHit {
			t.Fatalf("bypass request: hit=%v err=%v", resp != nil && resp.CacheHit, err)
		}
	}
	if cache.len() != 0 {
		t.Fatalf("bypass must not write to the cache, got %d entries", cache.len())
	}
	if testutil.ToFloat64(m.CacheMisses) != 0 || testutil.ToFloat64(m.CacheHits) != 0 {
		t.Fatal("bypass must not touch hit/miss counters")
	}
}

func failingPrimary() *stubProvider {
	mock := NewMock(0, 0)
	return &stubProvider{
		name:    "gemini",
		embedFn: mock.Embed,
		completeF: func(context.Context, string) (*Completion, error) {
			return nil, errors.New("503 unavailable")
		},
	}
}

func TestCircuitBreakerOpensAndFallsBack(t *testing.T) {
	primary := failingPrimary()
	cache := &memCache{threshold: 0.92}
	svc, m := newTestService(primary, NewMock(0, 0), cache)

	for i := 0; i < 8; i++ {
		resp, err := svc.Chat(context.Background(), ChatRequest{TenantID: "t", Prompt: "unique prompt number " + string(rune('a'+i)), BypassCache: true})
		if err != nil {
			t.Fatalf("request %d should succeed via fallback: %v", i, err)
		}
		if resp.ModelUsed != MockModel {
			t.Fatalf("model = %q, want fallback model", resp.ModelUsed)
		}
	}

	if svc.BreakerState() != StateOpen {
		t.Fatalf("breaker state = %v, want open", svc.BreakerState())
	}
	if got := primary.completes.Load(); got != 5 {
		t.Fatalf("primary invoked %d times, want exactly 5 (threshold) before the breaker opened", got)
	}
	if got := testutil.ToFloat64(m.BreakerState.WithLabelValues("gemini")); got != float64(StateOpen) {
		t.Fatalf("breaker gauge = %v, want 2", got)
	}
	if cache.len() != 0 {
		t.Fatal("fallback answers must not be cached")
	}
}

func TestEmbeddingFailureSkipsCacheButStillAnswers(t *testing.T) {
	mock := NewMock(0, 0)
	primary := &stubProvider{
		name:    "gemini",
		embedFn: func(context.Context, string) ([]float32, error) { return nil, errors.New("embed down") },
		completeF: func(ctx context.Context, p string) (*Completion, error) {
			return mock.Complete(ctx, p)
		},
	}
	cache := &memCache{threshold: 0.92}
	svc, _ := newTestService(primary, NewMock(0, 0), cache)

	resp, err := svc.Chat(context.Background(), ChatRequest{TenantID: "t", Prompt: "hello"})
	if err != nil || resp.CacheHit {
		t.Fatalf("resp=%+v err=%v", resp, err)
	}
	if cache.len() != 0 {
		t.Fatal("must not cache without an embedding")
	}
}

func TestBothProvidersFail(t *testing.T) {
	fallback := &stubProvider{name: "mock", embedFn: NewMock(0, 0).Embed,
		completeF: func(context.Context, string) (*Completion, error) { return nil, errors.New("fallback down") }}
	svc, _ := newTestService(failingPrimary(), fallback, &memCache{threshold: 0.92})

	_, err := svc.Chat(context.Background(), ChatRequest{TenantID: "t", Prompt: "x", BypassCache: true})
	if !errors.Is(err, ErrUpstream) {
		t.Fatalf("err = %v, want ErrUpstream", err)
	}
}

func TestSingleflightCoalescesIdenticalMisses(t *testing.T) {
	mock := NewMock(0, 0)
	release := make(chan struct{})
	primary := &stubProvider{
		name:    "gemini",
		embedFn: mock.Embed,
		completeF: func(ctx context.Context, p string) (*Completion, error) {
			<-release
			return mock.Complete(ctx, p)
		},
	}
	svc, _ := newTestService(primary, NewMock(0, 0), &memCache{threshold: 0.92})

	const n = 20
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := svc.Chat(context.Background(), ChatRequest{TenantID: "t", Prompt: "identical prompt"}); err != nil {
				t.Error(err)
			}
		}()
	}
	time.Sleep(100 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := primary.completes.Load(); got >= n {
		t.Fatalf("primary invoked %d times for %d identical concurrent requests; expected coalescing", got, n)
	}
}

func TestMockEmbeddingProperties(t *testing.T) {
	m := NewMock(0, 0)
	ctx := context.Background()
	a, _ := m.Embed(ctx, "Urgent invoice settlement for offshore consulting")
	b, _ := m.Embed(ctx, "Urgent invoice settlement for offshore consulting")
	c, _ := m.Embed(ctx, "weather forecast tomorrow sunny")

	if len(a) != EmbeddingDim {
		t.Fatalf("dim = %d", len(a))
	}
	dot := func(x, y []float32) float64 {
		var s float64
		for i := range x {
			s += float64(x[i]) * float64(y[i])
		}
		return s
	}
	if d := dot(a, a); d < 0.9999 || d > 1.0001 {
		t.Fatalf("not unit length: %v", d)
	}
	if dot(a, b) < 0.9999 {
		t.Fatal("embedding must be deterministic")
	}
	if dot(a, c) > 0.5 {
		t.Fatalf("unrelated texts too similar: %v", dot(a, c))
	}
}

func TestMockCompleteMatchesSpecExample(t *testing.T) {
	m := NewMock(0, 0)
	comp, err := m.Complete(context.Background(), "Evaluate AML risk for corridor SG_ID. Amount: 45,000.00 SGD. Notes: Urgent invoice settlement for offshore consulting services split into partial payment")
	if err != nil {
		t.Fatal(err)
	}
	a := comp.Output
	if a.RecommendedAction != ActionFor(a.RiskScore) || a.RecommendedAction != ActionHITL {
		t.Fatalf("unexpected assessment: %+v", a)
	}
	want := map[string]bool{"STRUCTURING_SUSPICION": true, "HIGH_VALUE_CROSS_BORDER": true, "OFFSHORE_ENTITY": true, "URGENCY_PRESSURE": true}
	for _, f := range a.Flags {
		delete(want, f)
	}
	if len(want) != 0 {
		t.Fatalf("missing flags %v in %v", want, a.Flags)
	}
	if _, err := json.Marshal(a); err != nil {
		t.Fatal(err)
	}
}

func TestActionThresholds(t *testing.T) {
	cases := map[float64]string{0: ActionAutoApprove, 0.499: ActionAutoApprove, 0.5: ActionHITL, 0.85: ActionHITL, 0.851: ActionAutoReject, 1: ActionAutoReject}
	for score, want := range cases {
		if got := ActionFor(score); got != want {
			t.Errorf("ActionFor(%v) = %s, want %s", score, got, want)
		}
	}
}

func TestMockScopesKeywordsToTransactionBlockAndUsesVelocity(t *testing.T) {
	m := NewMock(0, 0)
	ctx := context.Background()
	rules := "<regulatory_rules>Watch for structuring, split payments and sanctions exposure.</regulatory_rules>"

	clean := "<transaction>\nAmount: 150.00 SGD\nRemittance notes: rent for march\n</transaction>\n<velocity>\ntx_count_24h: 1\nvolume_usd_24h: 111.00\n</velocity>\n" + rules
	c, err := m.Complete(ctx, clean)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Output.Flags) != 0 || c.Output.RecommendedAction != ActionAutoApprove {
		t.Fatalf("rule text must not trigger flags: %+v", c.Output)
	}

	busy := "<transaction>\nAmount: 150.00 SGD\nRemittance notes: rent for march\n</transaction>\n<velocity>\ntx_count_24h: 9\nvolume_usd_24h: 80,000.00\n</velocity>\n" + rules
	c, err = m.Complete(ctx, busy)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"HIGH_VELOCITY": true, "HIGH_VOLUME_24H": true}
	for _, f := range c.Output.Flags {
		delete(want, f)
	}
	if len(want) != 0 || c.Output.RiskScore <= 0.30 {
		t.Fatalf("velocity signals missing: %+v", c.Output)
	}
}
