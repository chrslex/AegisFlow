package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/aegisflow/gateway-go/internal/idempotency"
	"github.com/aegisflow/gateway-go/internal/workflow"
)

const (
	defaultTenantID  = "default-tenant"
	maxIdempotencyID = 128
	maxPartyIDLen    = 64
	maxNotesBytes    = 4096
	maxEvaluateBody  = 64 << 10
)

var (
	corridorRe = regexp.MustCompile(`^[A-Z0-9_]{2,16}$`)
	currencyRe = regexp.MustCompile(`^[A-Z]{3}$`)
)

type evaluateRequest struct {
	SenderID        string      `json:"sender_id"`
	ReceiverID      string      `json:"receiver_id"`
	Corridor        string      `json:"corridor"`
	Amount          json.Number `json:"amount"`
	Currency        string      `json:"currency"`
	RemittanceNotes string      `json:"remittance_notes"`
}

type evaluateResponse struct {
	WorkflowID       string    `json:"workflow_id"`
	Status           string    `json:"status"`
	IdempotentReplay bool      `json:"idempotent_replay"`
	CreatedAt        time.Time `json:"created_at"`
}

func validIdempotencyKey(k string) bool {
	if k == "" || len(k) > maxIdempotencyID {
		return false
	}
	for i := 0; i < len(k); i++ {
		if k[i] < 0x21 || k[i] > 0x7e {
			return false
		}
	}
	return true
}

func (r evaluateRequest) validate() (workflow.NewEvaluation, string) {
	var in workflow.NewEvaluation
	switch {
	case r.SenderID == "" || len(r.SenderID) > maxPartyIDLen:
		return in, "sender_id is required (max 64 chars)"
	case r.ReceiverID == "" || len(r.ReceiverID) > maxPartyIDLen:
		return in, "receiver_id is required (max 64 chars)"
	case !corridorRe.MatchString(r.Corridor):
		return in, "corridor must be 2-16 chars of A-Z, 0-9 or _ (e.g. SG_ID)"
	case !currencyRe.MatchString(r.Currency):
		return in, "currency must be a 3-letter uppercase ISO 4217 code"
	case len(r.RemittanceNotes) > maxNotesBytes:
		return in, "remittance_notes exceeds 4096 bytes"
	}
	amount, err := workflow.NormalizeAmount(r.Amount.String())
	if err != nil {
		return in, err.Error()
	}
	return workflow.NewEvaluation{
		SenderID:        r.SenderID,
		ReceiverID:      r.ReceiverID,
		Corridor:        r.Corridor,
		Amount:          amount,
		Currency:        r.Currency,
		RemittanceNotes: r.RemittanceNotes,
	}, ""
}

func (h *handler) evaluateTransaction(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("X-Idempotency-Key")
	if !validIdempotencyKey(key) {
		writeError(w, http.StatusBadRequest, "invalid_idempotency_key",
			"X-Idempotency-Key header is required (1-128 visible ASCII characters)")
		return
	}
	tenant := strings.TrimSpace(r.Header.Get("X-Tenant-ID"))
	if tenant == "" {
		tenant = defaultTenantID
	}
	if len(tenant) > maxTenantIDLen {
		writeError(w, http.StatusBadRequest, "invalid_request", "X-Tenant-ID exceeds 64 chars")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxEvaluateBody)
	var req evaluateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must be valid JSON with a numeric amount")
		return
	}
	in, problem := req.validate()
	if problem != "" {
		writeError(w, http.StatusBadRequest, "invalid_request", problem)
		return
	}
	in.IdempotencyKey = key
	in.TenantID = tenant

	ctx, cancel := context.WithTimeout(r.Context(), h.RequestTimeout)
	defer cancel()

	if !h.allow(w, ctx, tenant, 1) {
		return
	}

	// Redis is a fast path plus an in-flight guard. If it is unavailable we
	// fall back to the database unique constraint, which alone guarantees
	// at-most-one workflow per key.
	var (
		redisOK  = true
		acquired bool
	)
	state, existingID, err := h.Idempotency.Begin(ctx, key)
	switch {
	case err != nil:
		redisOK = false
		h.Logger.Warn("idempotency store unavailable; relying on database constraint", "error", err)
	case state == idempotency.InProgress:
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusConflict, "request_in_progress", "a request with this idempotency key is still being processed")
		return
	case state == idempotency.Completed:
		if h.replay(w, ctx, in, existingID) {
			return
		}
	default:
		acquired = true
	}

	dbCtx, dbCancel := context.WithTimeout(ctx, h.DBWriteTimeout)
	defer dbCancel()
	sum, created, err := h.Workflows.CreateEvaluation(dbCtx, in)
	if err != nil {
		if acquired {
			h.releaseKey(key)
		}
		h.evaluateError(w, tenant, err)
		return
	}
	if redisOK {
		if err := h.Idempotency.Complete(context.WithoutCancel(ctx), key, sum.ID); err != nil {
			h.Logger.Warn("failed to record idempotency result", "error", err)
		}
	}
	if created {
		h.Metrics.WorkflowTransitions.WithLabelValues("NEW", sum.Status).Inc()
	}

	writeJSON(w, http.StatusAccepted, evaluateResponse{
		WorkflowID:       sum.ID,
		Status:           sum.Status,
		IdempotentReplay: !created,
		CreatedAt:        sum.CreatedAt,
	})
}

// replay answers from the existing workflow referenced by the Redis entry. It
// returns false when the entry is stale (workflow gone) so the caller can fall
// through to the normal creation path.
func (h *handler) replay(w http.ResponseWriter, ctx context.Context, in workflow.NewEvaluation, id string) bool {
	dbCtx, cancel := context.WithTimeout(ctx, h.DBWriteTimeout)
	defer cancel()

	wf, err := h.Workflows.Get(dbCtx, id)
	if errors.Is(err, workflow.ErrNotFound) {
		return false
	}
	if err != nil {
		h.Logger.Error("idempotent replay lookup failed", "error", err)
		writeError(w, http.StatusInternalServerError, "internal", "internal error")
		return true
	}
	if !wf.Matches(in) {
		writeError(w, http.StatusUnprocessableEntity, "idempotency_key_reuse", workflow.ErrIdempotencyMismatch.Error())
		return true
	}
	writeJSON(w, http.StatusAccepted, evaluateResponse{
		WorkflowID: wf.ID, Status: wf.Status, IdempotentReplay: true, CreatedAt: wf.CreatedAt,
	})
	return true
}

func (h *handler) releaseKey(key string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := h.Idempotency.Release(ctx, key); err != nil {
		h.Logger.Warn("failed to release idempotency key", "error", err)
	}
}

func (h *handler) evaluateError(w http.ResponseWriter, tenant string, err error) {
	switch {
	case errors.Is(err, workflow.ErrIdempotencyMismatch):
		writeError(w, http.StatusUnprocessableEntity, "idempotency_key_reuse", err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, "timeout", "request timed out")
	case errors.Is(err, context.Canceled):
		w.WriteHeader(499)
	default:
		h.Logger.Error("evaluate-transaction failed", "tenant_id", tenant, "error", err)
		writeError(w, http.StatusInternalServerError, "internal", "internal error")
	}
}
