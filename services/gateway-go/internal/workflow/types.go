package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"time"

	"github.com/google/uuid"
)

const (
	StatusPendingAgentReview = "PENDING_AGENT_REVIEW"
	StatusAutoApproved       = "AUTO_APPROVED"
	StatusRequiresHITL       = "REQUIRES_HITL_APPROVAL"
	StatusAutoRejected       = "AUTO_REJECTED"
	StatusHITLApproved       = "HITL_APPROVED"
	StatusHITLRejected       = "HITL_REJECTED"
)

const (
	TopicEvaluationRequested = "tx.evaluation.requested"
	TopicAgentCompleted      = "tx.agent.completed"
	TopicAuditLog            = "audit.immutable.log"
)

const (
	DecisionApprove = "APPROVE"
	DecisionReject  = "REJECT"
)

var (
	ErrNotFound            = errors.New("workflow not found")
	ErrVersionConflict     = errors.New("workflow was modified concurrently")
	ErrIdempotencyMismatch = errors.New("idempotency key was already used with a different payload")
	ErrInvalidAgentResult  = errors.New("invalid agent result")
)

// InvalidStateError is returned when a decision targets a workflow that is not
// awaiting human review.
type InvalidStateError struct{ Current string }

func (e *InvalidStateError) Error() string {
	return fmt.Sprintf("workflow is in status %s, not %s", e.Current, StatusRequiresHITL)
}

// Summary is the subset of a workflow returned on creation and replay.
type Summary struct {
	ID        string    `json:"workflow_id"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

type Workflow struct {
	ID              string          `json:"id"`
	IdempotencyKey  string          `json:"idempotency_key"`
	SenderID        string          `json:"sender_id"`
	ReceiverID      string          `json:"receiver_id"`
	Corridor        string          `json:"corridor"`
	Amount          json.Number     `json:"amount"`
	Currency        string          `json:"currency"`
	RemittanceNotes string          `json:"remittance_notes"`
	Status          string          `json:"status"`
	RiskScore       *json.Number    `json:"risk_score"`
	AgentReasoning  json.RawMessage `json:"agent_reasoning"`
	ReviewerID      *string         `json:"reviewer_id"`
	ReviewNotes     *string         `json:"review_notes"`
	Version         int             `json:"version"`
	CreatedAt       time.Time       `json:"created_at"`
	UpdatedAt       time.Time       `json:"updated_at"`
}

type NewEvaluation struct {
	IdempotencyKey  string
	TenantID        string
	SenderID        string
	ReceiverID      string
	Corridor        string
	Amount          string // normalized decimal with exactly two fraction digits
	Currency        string
	RemittanceNotes string
}

type DecideParams struct {
	WorkflowID      string
	ReviewerID      string
	Decision        string
	ReviewNotes     string
	ExpectedVersion *int
}

type DecideResult struct {
	WorkflowID string    `json:"workflow_id"`
	Status     string    `json:"status"`
	Version    int       `json:"version"`
	ReviewerID string    `json:"reviewer_id"`
	DecidedAt  time.Time `json:"decided_at"`
}

// EvaluationRequestedEvent is the payload of tx.evaluation.requested.
// Amount is a decimal string so no precision is lost for consumers.
type EvaluationRequestedEvent struct {
	EventID         string    `json:"event_id"`
	EventType       string    `json:"event_type"`
	WorkflowID      string    `json:"workflow_id"`
	TenantID        string    `json:"tenant_id"`
	IdempotencyKey  string    `json:"idempotency_key"`
	SenderID        string    `json:"sender_id"`
	ReceiverID      string    `json:"receiver_id"`
	Corridor        string    `json:"corridor"`
	Amount          string    `json:"amount"`
	Currency        string    `json:"currency"`
	RemittanceNotes string    `json:"remittance_notes"`
	CreatedAt       time.Time `json:"created_at"`
}

// AuditEvent is the payload of audit.immutable.log.
type AuditEvent struct {
	EventID    string    `json:"event_id"`
	EventType  string    `json:"event_type"`
	WorkflowID string    `json:"workflow_id"`
	FromStatus string    `json:"from_status"`
	ToStatus   string    `json:"to_status"`
	Version    int       `json:"version"`
	Trigger    string    `json:"trigger"`
	ActorID    string    `json:"actor_id"`
	Notes      string    `json:"notes,omitempty"`
	OccurredAt time.Time `json:"occurred_at"`
}

var amountRe = regexp.MustCompile(`^(\d{1,16})(?:\.(\d{1,2}))?$`)

// NormalizeAmount validates a positive decimal that fits NUMERIC(18,2) and
// returns it with exactly two fraction digits ("45000" -> "45000.00").
func NormalizeAmount(s string) (string, error) {
	m := amountRe.FindStringSubmatch(s)
	if m == nil {
		return "", errors.New("amount must be a positive decimal with at most 16 integer and 2 fraction digits")
	}
	frac := m[2]
	for len(frac) < 2 {
		frac += "0"
	}
	out := m[1] + "." + frac
	allZero := true
	for _, c := range out {
		if c != '0' && c != '.' {
			allZero = false
			break
		}
	}
	if allZero {
		return "", errors.New("amount must be greater than zero")
	}
	return out, nil
}

// AgentCompletedEvent is the subset of tx.agent.completed the gateway needs.
// Unknown fields are ignored so the agent can evolve its payload.
type AgentCompletedEvent struct {
	EventID        string          `json:"event_id"`
	EventType      string          `json:"event_type"`
	WorkflowID     string          `json:"workflow_id"`
	RiskScore      json.Number     `json:"risk_score"`
	AgentReasoning json.RawMessage `json:"agent_reasoning"`
}

// AgentResult is a validated agent verdict ready to be applied.
type AgentResult struct {
	WorkflowID     string
	RiskScoreMilli int // risk score in thousandths, 0..1000
	AgentReasoning json.RawMessage
}

type ApplyResult struct {
	// Applied is false when the workflow had already left PENDING_AGENT_REVIEW
	// (e.g. a redelivered message); nothing was changed in that case.
	Applied    bool
	FromStatus string
	ToStatus   string
	Version    int
}

// ParseAgentResult validates the event. Failures wrap ErrInvalidAgentResult
// and are permanent: retrying the same message can never succeed.
func ParseAgentResult(ev AgentCompletedEvent) (AgentResult, error) {
	id, err := uuid.Parse(ev.WorkflowID)
	if err != nil {
		return AgentResult{}, fmt.Errorf("%w: workflow_id: %v", ErrInvalidAgentResult, err)
	}
	score, err := strconv.ParseFloat(ev.RiskScore.String(), 64)
	if err != nil || math.IsNaN(score) || score < 0 || score > 1 {
		return AgentResult{}, fmt.Errorf("%w: risk_score %q must be a number in [0,1]", ErrInvalidAgentResult, ev.RiskScore)
	}
	reasoning := ev.AgentReasoning
	if len(reasoning) == 0 || string(reasoning) == "null" {
		reasoning = json.RawMessage(`{}`)
	}
	if !json.Valid(reasoning) {
		return AgentResult{}, fmt.Errorf("%w: agent_reasoning is not valid JSON", ErrInvalidAgentResult)
	}
	return AgentResult{
		WorkflowID:     id.String(),
		RiskScoreMilli: int(math.Round(score * 1000)),
		AgentReasoning: reasoning,
	}, nil
}

// StatusForRiskScore applies the SPEC.md §2.4 thresholds to the score rounded
// to the three decimals stored in NUMERIC(4,3):
//
//	< 0.50 AUTO_APPROVED, 0.50..0.85 REQUIRES_HITL_APPROVAL, > 0.85 AUTO_REJECTED
func StatusForRiskScore(milli int) string {
	switch {
	case milli < 500:
		return StatusAutoApproved
	case milli <= 850:
		return StatusRequiresHITL
	default:
		return StatusAutoRejected
	}
}
