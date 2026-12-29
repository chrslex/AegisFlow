package api

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"

	"github.com/aegisflow/gateway-go/internal/llmproxy"
	"github.com/aegisflow/gateway-go/internal/ratelimit"
)

const maxTenantIDLen = 64

type chatRequest struct {
	TenantID    string `json:"tenant_id"`
	Prompt      string `json:"prompt"`
	BypassCache bool   `json:"bypass_cache"`
}

// estimateTokens approximates input tokens (~4 bytes/token) plus a reserve for
// the completion, so the TPM bucket reflects the full cost of the call.
func estimateTokens(prompt string, completionReserve int) int {
	return len(prompt)/4 + 1 + completionReserve
}

func (h *handler) chat(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, int64(h.MaxPromptBytes)+4096)

	var req chatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must be valid JSON")
		return
	}
	switch {
	case req.TenantID == "" || len(req.TenantID) > maxTenantIDLen:
		writeError(w, http.StatusBadRequest, "invalid_request", "tenant_id is required (max 64 chars)")
		return
	case req.Prompt == "":
		writeError(w, http.StatusBadRequest, "invalid_request", "prompt is required")
		return
	case len(req.Prompt) > h.MaxPromptBytes:
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "prompt exceeds maximum size")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), h.RequestTimeout)
	defer cancel()

	if !h.allow(w, ctx, req.TenantID, estimateTokens(req.Prompt, h.CompletionTokenReserve)) {
		return
	}

	resp, err := h.Chat.Chat(ctx, llmproxy.ChatRequest{
		TenantID:    req.TenantID,
		Prompt:      req.Prompt,
		BypassCache: req.BypassCache,
	})
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, resp)
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, "timeout", "request timed out")
	case errors.Is(err, context.Canceled):
		// client went away; nothing useful to write
		w.WriteHeader(499)
	case errors.Is(err, llmproxy.ErrUpstream):
		h.Logger.Error("llm upstream failure", "tenant_id", req.TenantID, "error", err)
		writeError(w, http.StatusBadGateway, "upstream_unavailable", "no LLM provider available")
	default:
		h.Logger.Error("chat failed", "tenant_id", req.TenantID, "error", err)
		writeError(w, http.StatusInternalServerError, "internal", "internal error")
	}
}

// allow debits the tenant's rate-limit buckets and writes the rejection
// response itself, returning false when the request must not proceed.
func (h *handler) allow(w http.ResponseWriter, ctx context.Context, tenantID string, tokens int) bool {
	rlCtx, cancel := context.WithTimeout(ctx, h.RedisTimeout)
	defer cancel()

	decision, err := h.Limiter.Allow(rlCtx, tenantID, tokens)
	if err != nil {
		h.Logger.Error("rate limiter unavailable", "error", err)
		writeError(w, http.StatusServiceUnavailable, "ratelimiter_unavailable", "rate limiter unavailable")
		return false
	}
	if decision.Allowed {
		return true
	}

	h.Metrics.RateLimitRejected.WithLabelValues(tenantID, decision.Reason).Inc()
	if decision.Reason == ratelimit.ReasonRequestLarge {
		writeError(w, http.StatusRequestEntityTooLarge, "request_too_large", "estimated token cost exceeds the tenant token budget")
		return false
	}
	retrySecs := int(math.Ceil(decision.RetryAfter.Seconds()))
	if retrySecs < 1 {
		retrySecs = 1
	}
	w.Header().Set("Retry-After", strconv.Itoa(retrySecs))
	writeJSON(w, http.StatusTooManyRequests, map[string]any{
		"error":          "rate_limited",
		"reason":         decision.Reason,
		"retry_after_ms": decision.RetryAfter.Milliseconds(),
	})
	return false
}
