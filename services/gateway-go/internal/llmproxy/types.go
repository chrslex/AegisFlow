package llmproxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
)

const EmbeddingDim = 768

const (
	ActionAutoApprove = "AUTO_APPROVED"
	ActionHITL        = "REQUIRES_HITL_APPROVAL"
	ActionAutoReject  = "AUTO_REJECTED"
)

var ErrUpstream = errors.New("llm upstream unavailable")

type RiskAssessment struct {
	RiskScore         float64  `json:"risk_score"`
	Flags             []string `json:"flags"`
	Reasoning         string   `json:"reasoning"`
	RecommendedAction string   `json:"recommended_action"`
}

// ActionFor maps a risk score onto the workflow thresholds from SPEC.md §2.4.
func ActionFor(score float64) string {
	switch {
	case score < 0.50:
		return ActionAutoApprove
	case score <= 0.85:
		return ActionHITL
	default:
		return ActionAutoReject
	}
}

// Normalize validates the assessment and derives recommended_action from the
// score so the action can never contradict the score.
func (r *RiskAssessment) Normalize() error {
	if math.IsNaN(r.RiskScore) || r.RiskScore < 0 || r.RiskScore > 1 {
		return fmt.Errorf("risk_score %v out of range [0,1]", r.RiskScore)
	}
	if r.Reasoning == "" {
		return errors.New("reasoning is empty")
	}
	if r.Flags == nil {
		r.Flags = []string{}
	}
	r.RecommendedAction = ActionFor(r.RiskScore)
	return nil
}

type Completion struct {
	Output     RiskAssessment
	Model      string
	TokensUsed int
}

type Provider interface {
	Name() string
	Embed(ctx context.Context, text string) ([]float32, error)
	Complete(ctx context.Context, prompt string) (*Completion, error)
}

type ChatRequest struct {
	TenantID    string
	Prompt      string
	BypassCache bool
}

type ChatResponse struct {
	CacheHit  bool            `json:"cache_hit"`
	ModelUsed string          `json:"model_used"`
	LatencyMS int64           `json:"latency_ms"`
	Output    json.RawMessage `json:"output"`
}
