package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/aegisflow/gateway-go/internal/idempotency"
	"github.com/aegisflow/gateway-go/internal/llmproxy"
	"github.com/aegisflow/gateway-go/internal/metrics"
	"github.com/aegisflow/gateway-go/internal/ratelimit"
	"github.com/aegisflow/gateway-go/internal/workflow"
)

type ChatService interface {
	Chat(ctx context.Context, req llmproxy.ChatRequest) (*llmproxy.ChatResponse, error)
}

type Limiter interface {
	Allow(ctx context.Context, tenantID string, tokens int) (ratelimit.Decision, error)
}

type WorkflowStore interface {
	CreateEvaluation(ctx context.Context, in workflow.NewEvaluation) (workflow.Summary, bool, error)
	Get(ctx context.Context, id string) (*workflow.Workflow, error)
	Decide(ctx context.Context, p workflow.DecideParams) (*workflow.DecideResult, error)
}

type IdempotencyStore interface {
	Begin(ctx context.Context, key string) (idempotency.State, string, error)
	Complete(ctx context.Context, key, workflowID string) error
	Release(ctx context.Context, key string) error
}

type Pinger func(ctx context.Context) error

type Deps struct {
	Chat    ChatService
	Limiter Limiter
	Metrics *metrics.Metrics

	Workflows   WorkflowStore
	Idempotency IdempotencyStore
	Logger      *slog.Logger
	Ready       []Pinger

	RequestTimeout         time.Duration
	DBWriteTimeout         time.Duration
	RedisTimeout           time.Duration
	MaxPromptBytes         int
	CompletionTokenReserve int
}

type handler struct {
	Deps
}

func NewHandler(d Deps) http.Handler {
	h := &handler{d}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/v1/llm/chat", h.chat)
	mux.HandleFunc("POST /api/v1/evaluate-transaction", h.evaluateTransaction)
	mux.HandleFunc("GET /api/v1/workflows/{id}", h.getWorkflow)
	mux.HandleFunc("POST /api/v1/workflows/{id}/decide", h.decideWorkflow)
	mux.HandleFunc("GET /healthz", h.healthz)
	mux.HandleFunc("GET /readyz", h.readyz)
	mux.Handle("GET /metrics", d.Metrics.Handler())
	return h.middleware(mux)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]string{"error": code, "message": msg})
}

func (h *handler) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *handler) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	for _, ping := range h.Ready {
		if err := ping(ctx); err != nil {
			h.Logger.Warn("readiness check failed", "error", err)
			writeError(w, http.StatusServiceUnavailable, "not_ready", "dependency unavailable")
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}
