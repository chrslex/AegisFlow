package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/aegisflow/gateway-go/internal/llmproxy"
	"github.com/aegisflow/gateway-go/internal/metrics"
	"github.com/aegisflow/gateway-go/internal/ratelimit"
)

type fakeChat struct {
	resp *llmproxy.ChatResponse
	err  error
	got  llmproxy.ChatRequest
}

func (f *fakeChat) Chat(_ context.Context, req llmproxy.ChatRequest) (*llmproxy.ChatResponse, error) {
	f.got = req
	return f.resp, f.err
}

type fakeLimiter struct {
	d   ratelimit.Decision
	err error
}

func (f *fakeLimiter) Allow(context.Context, string, int) (ratelimit.Decision, error) {
	return f.d, f.err
}

func setup(chat *fakeChat, lim *fakeLimiter) (http.Handler, *metrics.Metrics) {
	m := metrics.New()
	return NewHandler(Deps{
		Chat: chat, Limiter: lim, Metrics: m,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		RequestTimeout: time.Second, RedisTimeout: time.Second,
		MaxPromptBytes: 1024, CompletionTokenReserve: 256,
	}), m
}

func post(h http.Handler, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/internal/v1/llm/chat", strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestChatSuccess(t *testing.T) {
	chat := &fakeChat{resp: &llmproxy.ChatResponse{
		CacheHit: true, ModelUsed: "gemini-2.5-flash", LatencyMS: 8,
		Output: json.RawMessage(`{"risk_score":0.72}`),
	}}
	h, m := setup(chat, &fakeLimiter{d: ratelimit.Decision{Allowed: true}})

	rec := post(h, `{"tenant_id":"internal-agent","prompt":"Evaluate AML risk","bypass_cache":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body)
	}
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	if out["cache_hit"] != true || out["model_used"] != "gemini-2.5-flash" || out["latency_ms"] != float64(8) {
		t.Fatalf("unexpected body: %s", rec.Body)
	}
	if !chat.got.BypassCache || chat.got.TenantID != "internal-agent" {
		t.Fatalf("request not propagated: %+v", chat.got)
	}
	if got := testutil.ToFloat64(m.HTTPRequests.WithLabelValues("POST", "/internal/v1/llm/chat", "200")); got != 1 {
		t.Fatalf("http_requests_total = %v", got)
	}
}

func TestChatValidation(t *testing.T) {
	h, _ := setup(&fakeChat{}, &fakeLimiter{d: ratelimit.Decision{Allowed: true}})
	cases := map[string]struct {
		body string
		want int
	}{
		"bad json":     {`{`, http.StatusBadRequest},
		"no tenant":    {`{"prompt":"x"}`, http.StatusBadRequest},
		"no prompt":    {`{"tenant_id":"t"}`, http.StatusBadRequest},
		"prompt big":   {`{"tenant_id":"t","prompt":"` + strings.Repeat("a", 2000) + `"}`, http.StatusRequestEntityTooLarge},
		"long tenant":  {`{"tenant_id":"` + strings.Repeat("t", 65) + `","prompt":"x"}`, http.StatusBadRequest},
		"body too big": {`{"tenant_id":"t","prompt":"` + strings.Repeat("a", 10000) + `"}`, http.StatusRequestEntityTooLarge},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if rec := post(h, c.body); rec.Code != c.want {
				t.Fatalf("status = %d, want %d (%s)", rec.Code, c.want, rec.Body)
			}
		})
	}
}

func TestChatRateLimited(t *testing.T) {
	h, m := setup(&fakeChat{}, &fakeLimiter{d: ratelimit.Decision{Reason: ratelimit.ReasonRPM, RetryAfter: 1500 * time.Millisecond}})

	rec := post(h, `{"tenant_id":"noisy","prompt":"x"}`)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d", rec.Code)
	}
	if rec.Header().Get("Retry-After") != "2" {
		t.Fatalf("Retry-After = %q, want 2", rec.Header().Get("Retry-After"))
	}
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	if out["reason"] != "rpm" || out["retry_after_ms"] != float64(1500) {
		t.Fatalf("body = %s", rec.Body)
	}
	if got := testutil.ToFloat64(m.RateLimitRejected.WithLabelValues("noisy", "rpm")); got != 1 {
		t.Fatalf("rejected metric = %v", got)
	}
}

func TestChatRequestTooLargeForBudget(t *testing.T) {
	h, _ := setup(&fakeChat{}, &fakeLimiter{d: ratelimit.Decision{Reason: ratelimit.ReasonRequestLarge}})
	if rec := post(h, `{"tenant_id":"t","prompt":"x"}`); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestChatErrorMapping(t *testing.T) {
	cases := map[string]struct {
		err  error
		want int
	}{
		"upstream": {llmproxy.ErrUpstream, http.StatusBadGateway},
		"timeout":  {context.DeadlineExceeded, http.StatusGatewayTimeout},
		"other":    {errors.New("boom"), http.StatusInternalServerError},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			h, _ := setup(&fakeChat{err: c.err}, &fakeLimiter{d: ratelimit.Decision{Allowed: true}})
			if rec := post(h, `{"tenant_id":"t","prompt":"x"}`); rec.Code != c.want {
				t.Fatalf("status = %d, want %d", rec.Code, c.want)
			}
		})
	}
}

func TestLimiterFailureFailsClosed(t *testing.T) {
	h, _ := setup(&fakeChat{}, &fakeLimiter{err: errors.New("redis down")})
	if rec := post(h, `{"tenant_id":"t","prompt":"x"}`); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestHealthAndMetricsEndpoints(t *testing.T) {
	h, _ := setup(&fakeChat{}, &fakeLimiter{})
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d", path, rec.Code)
		}
	}
}
