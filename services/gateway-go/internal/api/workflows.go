package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/google/uuid"

	"github.com/aegisflow/gateway-go/internal/workflow"
)

const maxReviewNotesBytes = 4096

type decideRequest struct {
	ReviewerID      string `json:"reviewer_id"`
	Decision        string `json:"decision"`
	ReviewNotes     string `json:"review_notes"`
	ExpectedVersion *int   `json:"expected_version"`
}

func parseWorkflowID(w http.ResponseWriter, r *http.Request) (string, bool) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_workflow_id", "workflow id must be a UUID")
		return "", false
	}
	return id.String(), true
}

func (h *handler) getWorkflow(w http.ResponseWriter, r *http.Request) {
	id, ok := parseWorkflowID(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), h.DBWriteTimeout)
	defer cancel()

	wf, err := h.Workflows.Get(ctx, id)
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, wf)
	case errors.Is(err, workflow.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "workflow not found")
	default:
		h.Logger.Error("get workflow failed", "workflow_id", id, "error", err)
		writeError(w, http.StatusInternalServerError, "internal", "internal error")
	}
}

func (h *handler) decideWorkflow(w http.ResponseWriter, r *http.Request) {
	id, ok := parseWorkflowID(w, r)
	if !ok {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	var req decideRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must be valid JSON")
		return
	}
	switch {
	case req.ReviewerID == "" || len(req.ReviewerID) > maxPartyIDLen:
		writeError(w, http.StatusBadRequest, "invalid_request", "reviewer_id is required (max 64 chars)")
		return
	case req.Decision != workflow.DecisionApprove && req.Decision != workflow.DecisionReject:
		writeError(w, http.StatusBadRequest, "invalid_request", "decision must be APPROVE or REJECT")
		return
	case len(req.ReviewNotes) > maxReviewNotesBytes:
		writeError(w, http.StatusBadRequest, "invalid_request", "review_notes exceeds 4096 bytes")
		return
	case req.ExpectedVersion != nil && *req.ExpectedVersion < 1:
		writeError(w, http.StatusBadRequest, "invalid_request", "expected_version must be positive")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), h.DBWriteTimeout)
	defer cancel()

	res, err := h.Workflows.Decide(ctx, workflow.DecideParams{
		WorkflowID:      id,
		ReviewerID:      req.ReviewerID,
		Decision:        req.Decision,
		ReviewNotes:     req.ReviewNotes,
		ExpectedVersion: req.ExpectedVersion,
	})

	var stateErr *workflow.InvalidStateError
	switch {
	case err == nil:
		h.Metrics.WorkflowTransitions.WithLabelValues(workflow.StatusRequiresHITL, res.Status).Inc()
		writeJSON(w, http.StatusOK, res)
	case errors.Is(err, workflow.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "workflow not found")
	case errors.As(err, &stateErr):
		writeJSON(w, http.StatusConflict, map[string]string{
			"error":          "invalid_state",
			"message":        err.Error(),
			"current_status": stateErr.Current,
		})
	case errors.Is(err, workflow.ErrVersionConflict):
		writeError(w, http.StatusConflict, "version_conflict", err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, "timeout", "request timed out")
	default:
		h.Logger.Error("decide workflow failed", "workflow_id", id, "error", err)
		writeError(w, http.StatusInternalServerError, "internal", "internal error")
	}
}
