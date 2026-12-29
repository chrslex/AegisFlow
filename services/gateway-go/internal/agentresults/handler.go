package agentresults

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/aegisflow/gateway-go/internal/metrics"
	"github.com/aegisflow/gateway-go/internal/workflow"
)

type Applier interface {
	ApplyAgentResult(ctx context.Context, r workflow.AgentResult) (*workflow.ApplyResult, error)
}

type Handler struct {
	store   Applier
	m       *metrics.Metrics
	log     *slog.Logger
	timeout time.Duration
}

func NewHandler(store Applier, m *metrics.Metrics, log *slog.Logger, dbTimeout time.Duration) *Handler {
	return &Handler{store: store, m: m, log: log, timeout: dbTimeout}
}

const maxConflictRetries = 3

// Handle applies one tx.agent.completed message. A nil return means the
// message is fully disposed of (applied, duplicate, or permanently unusable)
// and its offset may be committed. A non-nil error is transient: the caller
// must retry the same message.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	var ev workflow.AgentCompletedEvent
	if err := json.Unmarshal(value, &ev); err != nil {
		h.log.Error("dropping malformed agent result", "error", err)
		return nil
	}
	res, err := workflow.ParseAgentResult(ev)
	if err != nil {
		h.log.Error("dropping invalid agent result", "event_id", ev.EventID, "workflow_id", ev.WorkflowID, "error", err)
		return nil
	}

	var applied *workflow.ApplyResult
	for attempt := 0; attempt < maxConflictRetries; attempt++ {
		dbCtx, cancel := context.WithTimeout(ctx, h.timeout)
		applied, err = h.store.ApplyAgentResult(dbCtx, res)
		cancel()
		if !errors.Is(err, workflow.ErrVersionConflict) {
			break
		}
	}

	switch {
	case err == nil && applied.Applied:
		h.m.WorkflowTransitions.WithLabelValues(applied.FromStatus, applied.ToStatus).Inc()
		h.log.Info("workflow evaluated", "workflow_id", res.WorkflowID, "to_status", applied.ToStatus,
			"risk_score_milli", res.RiskScoreMilli, "version", applied.Version)
		return nil
	case err == nil:
		h.log.Info("agent result already applied; skipping duplicate", "workflow_id", res.WorkflowID, "status", applied.FromStatus)
		return nil
	case errors.Is(err, workflow.ErrNotFound):
		h.log.Error("agent result for unknown workflow; dropping", "workflow_id", res.WorkflowID)
		return nil
	default:
		return err
	}
}
