package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

const workflowColumns = `id::text, idempotency_key, sender_id, receiver_id, corridor, amount::text, currency,
	remittance_notes, status, risk_score::text, agent_reasoning, reviewer_id, review_notes, version, created_at, updated_at`

func scanWorkflow(row pgx.Row) (*Workflow, error) {
	var (
		w      Workflow
		amount string
		risk   *string
	)
	err := row.Scan(&w.ID, &w.IdempotencyKey, &w.SenderID, &w.ReceiverID, &w.Corridor, &amount, &w.Currency,
		&w.RemittanceNotes, &w.Status, &risk, &w.AgentReasoning, &w.ReviewerID, &w.ReviewNotes, &w.Version, &w.CreatedAt, &w.UpdatedAt)
	if err != nil {
		return nil, err
	}
	w.CreatedAt, w.UpdatedAt = w.CreatedAt.UTC(), w.UpdatedAt.UTC()
	w.Amount = json.Number(amount)
	if risk != nil {
		n := json.Number(*risk)
		w.RiskScore = &n
	}
	return &w, nil
}

func (s *Store) Get(ctx context.Context, id string) (*Workflow, error) {
	w, err := scanWorkflow(s.pool.QueryRow(ctx, `SELECT `+workflowColumns+` FROM compliance_workflows WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow: %w", err)
	}
	return w, nil
}

// CreateEvaluation inserts the workflow and its tx.evaluation.requested outbox
// event in one transaction. The UNIQUE(idempotency_key) constraint is the
// source of truth for idempotency: when the key already exists the existing
// workflow is returned with created=false, or ErrIdempotencyMismatch if the
// payload differs from the original request.
func (s *Store) CreateEvaluation(ctx context.Context, in NewEvaluation) (sum Summary, created bool, err error) {
	id, err := uuid.NewV7()
	if err != nil {
		return Summary{}, false, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Summary{}, false, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	const insertWorkflow = `
INSERT INTO compliance_workflows (id, idempotency_key, sender_id, receiver_id, corridor, amount, currency, remittance_notes)
VALUES ($1, $2, $3, $4, $5, $6::numeric, $7, $8)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING status, created_at`

	sum.ID = id.String()
	err = tx.QueryRow(ctx, insertWorkflow, id, in.IdempotencyKey, in.SenderID, in.ReceiverID, in.Corridor,
		in.Amount, in.Currency, in.RemittanceNotes).Scan(&sum.Status, &sum.CreatedAt)
	sum.CreatedAt = sum.CreatedAt.UTC()
	if errors.Is(err, pgx.ErrNoRows) {
		_ = tx.Rollback(ctx)
		existing, err := s.getByIdempotencyKey(ctx, in.IdempotencyKey)
		if err != nil {
			return Summary{}, false, err
		}
		if !existing.Matches(in) {
			return Summary{}, false, ErrIdempotencyMismatch
		}
		return Summary{ID: existing.ID, Status: existing.Status, CreatedAt: existing.CreatedAt}, false, nil
	}
	if err != nil {
		return Summary{}, false, fmt.Errorf("insert workflow: %w", err)
	}

	payload, err := json.Marshal(EvaluationRequestedEvent{
		EventID:         uuid.NewString(),
		EventType:       TopicEvaluationRequested,
		WorkflowID:      sum.ID,
		TenantID:        in.TenantID,
		IdempotencyKey:  in.IdempotencyKey,
		SenderID:        in.SenderID,
		ReceiverID:      in.ReceiverID,
		Corridor:        in.Corridor,
		Amount:          in.Amount,
		Currency:        in.Currency,
		RemittanceNotes: in.RemittanceNotes,
		CreatedAt:       sum.CreatedAt,
	})
	if err != nil {
		return Summary{}, false, err
	}
	if err := insertOutbox(ctx, tx, id, TopicEvaluationRequested, payload); err != nil {
		return Summary{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Summary{}, false, fmt.Errorf("commit: %w", err)
	}
	return sum, true, nil
}

func (s *Store) getByIdempotencyKey(ctx context.Context, key string) (*Workflow, error) {
	w, err := scanWorkflow(s.pool.QueryRow(ctx, `SELECT `+workflowColumns+` FROM compliance_workflows WHERE idempotency_key = $1`, key))
	if err != nil {
		return nil, fmt.Errorf("load existing workflow for idempotency key: %w", err)
	}
	return w, nil
}

// Matches reports whether the stored workflow was created from the same payload.
func (w *Workflow) Matches(in NewEvaluation) bool {
	return w.SenderID == in.SenderID && w.ReceiverID == in.ReceiverID && w.Corridor == in.Corridor &&
		string(w.Amount) == in.Amount && w.Currency == in.Currency && w.RemittanceNotes == in.RemittanceNotes
}

// Decide applies a maker-checker decision with optimistic locking and writes
// the audit event to the outbox in the same transaction.
func (s *Store) Decide(ctx context.Context, p DecideParams) (*DecideResult, error) {
	var toStatus string
	switch p.Decision {
	case DecisionApprove:
		toStatus = StatusHITLApproved
	case DecisionReject:
		toStatus = StatusHITLRejected
	default:
		return nil, fmt.Errorf("unsupported decision %q", p.Decision)
	}

	id, err := uuid.Parse(p.WorkflowID)
	if err != nil {
		return nil, ErrNotFound
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	var (
		status  string
		version int
	)
	err = tx.QueryRow(ctx, `SELECT status, version FROM compliance_workflows WHERE id = $1`, id).Scan(&status, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("load workflow: %w", err)
	}
	if status != StatusRequiresHITL {
		return nil, &InvalidStateError{Current: status}
	}
	if p.ExpectedVersion != nil && *p.ExpectedVersion != version {
		return nil, ErrVersionConflict
	}

	const update = `
UPDATE compliance_workflows
SET status = $3, reviewer_id = $4, review_notes = NULLIF($5, ''), version = version + 1, updated_at = NOW()
WHERE id = $1 AND status = 'REQUIRES_HITL_APPROVAL' AND version = $2
RETURNING version, updated_at`

	res := &DecideResult{WorkflowID: p.WorkflowID, Status: toStatus, ReviewerID: p.ReviewerID}
	err = tx.QueryRow(ctx, update, id, version, toStatus, p.ReviewerID, p.ReviewNotes).Scan(&res.Version, &res.DecidedAt)
	res.DecidedAt = res.DecidedAt.UTC()
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrVersionConflict
	}
	if err != nil {
		return nil, fmt.Errorf("update workflow: %w", err)
	}

	payload, err := json.Marshal(AuditEvent{
		EventID:    uuid.NewString(),
		EventType:  "workflow.state_transition",
		WorkflowID: p.WorkflowID,
		FromStatus: status,
		ToStatus:   toStatus,
		Version:    res.Version,
		Trigger:    "HITL_DECISION",
		ActorID:    p.ReviewerID,
		Notes:      p.ReviewNotes,
		OccurredAt: res.DecidedAt.UTC().Truncate(time.Microsecond),
	})
	if err != nil {
		return nil, err
	}
	if err := insertOutbox(ctx, tx, id, TopicAuditLog, payload); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}
	return res, nil
}

func insertOutbox(ctx context.Context, tx pgx.Tx, aggregateID uuid.UUID, topic string, payload []byte) error {
	_, err := tx.Exec(ctx, `INSERT INTO outbox_events (aggregate_id, topic, payload) VALUES ($1, $2, $3)`, aggregateID, topic, payload)
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}

// ApplyAgentResult moves a workflow out of PENDING_AGENT_REVIEW using the
// agent's risk score, with optimistic locking, and records the transition in
// the outbox (audit.immutable.log) atomically. It is idempotent: a workflow
// that has already been evaluated is left untouched (Applied=false).
func (s *Store) ApplyAgentResult(ctx context.Context, r AgentResult) (*ApplyResult, error) {
	id, err := uuid.Parse(r.WorkflowID)
	if err != nil {
		return nil, ErrNotFound
	}
	toStatus := StatusForRiskScore(r.RiskScoreMilli)

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	var (
		status  string
		version int
	)
	err = tx.QueryRow(ctx, `SELECT status, version FROM compliance_workflows WHERE id = $1`, id).Scan(&status, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("load workflow: %w", err)
	}
	if status != StatusPendingAgentReview {
		return &ApplyResult{Applied: false, FromStatus: status, ToStatus: status, Version: version}, nil
	}

	const update = `
UPDATE compliance_workflows
SET status = $3, risk_score = $4::numeric, agent_reasoning = $5, version = version + 1, updated_at = NOW()
WHERE id = $1 AND status = 'PENDING_AGENT_REVIEW' AND version = $2
RETURNING version, updated_at`

	score := fmt.Sprintf("%d.%03d", r.RiskScoreMilli/1000, r.RiskScoreMilli%1000)
	var (
		newVersion int
		updatedAt  time.Time
	)
	err = tx.QueryRow(ctx, update, id, version, toStatus, score, []byte(r.AgentReasoning)).Scan(&newVersion, &updatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrVersionConflict
	}
	if err != nil {
		return nil, fmt.Errorf("update workflow: %w", err)
	}

	payload, err := json.Marshal(AuditEvent{
		EventID:    uuid.NewString(),
		EventType:  "workflow.state_transition",
		WorkflowID: r.WorkflowID,
		FromStatus: status,
		ToStatus:   toStatus,
		Version:    newVersion,
		Trigger:    "AGENT_EVALUATION",
		ActorID:    "agent-py",
		Notes:      "risk_score=" + score,
		OccurredAt: updatedAt.UTC().Truncate(time.Microsecond),
	})
	if err != nil {
		return nil, err
	}
	if err := insertOutbox(ctx, tx, id, TopicAuditLog, payload); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}
	return &ApplyResult{Applied: true, FromStatus: status, ToStatus: toStatus, Version: newVersion}, nil
}
