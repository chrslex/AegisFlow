package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aegisflow/gateway-go/internal/testutil"
)

func newEval(key string) NewEvaluation {
	return NewEvaluation{
		IdempotencyKey: key, TenantID: "default-tenant", SenderID: "USR-99281", ReceiverID: "MERCH-8812",
		Corridor: "SG_ID", Amount: "45000.00", Currency: "SGD", RemittanceNotes: "Urgent invoice settlement",
	}
}

func outboxCount(t *testing.T, pool *pgxpool.Pool, topic string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events WHERE topic = $1`, topic).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestCreateEvaluationWritesWorkflowAndOutboxAtomically(t *testing.T) {
	pool := testutil.NewDatabase(t)
	s := NewStore(pool)
	ctx := context.Background()

	sum, created, err := s.CreateEvaluation(ctx, newEval("key-1"))
	if err != nil || !created {
		t.Fatalf("create: created=%v err=%v", created, err)
	}
	if sum.Status != StatusPendingAgentReview {
		t.Fatalf("status = %s", sum.Status)
	}

	wf, err := s.Get(ctx, sum.ID)
	if err != nil {
		t.Fatal(err)
	}
	if wf.Amount != "45000.00" || wf.Version != 1 || wf.RiskScore != nil || wf.ReviewerID != nil {
		t.Fatalf("unexpected workflow: %+v", wf)
	}

	var topic, status string
	var payload []byte
	err = pool.QueryRow(ctx, `SELECT topic, status, payload FROM outbox_events WHERE aggregate_id = $1`, sum.ID).Scan(&topic, &status, &payload)
	if err != nil {
		t.Fatalf("outbox row: %v", err)
	}
	if topic != TopicEvaluationRequested || status != "PENDING" {
		t.Fatalf("outbox topic=%s status=%s", topic, status)
	}
	var ev EvaluationRequestedEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		t.Fatal(err)
	}
	if ev.WorkflowID != sum.ID || ev.Amount != "45000.00" || ev.Corridor != "SG_ID" || ev.TenantID != "default-tenant" || ev.EventID == "" {
		t.Fatalf("unexpected event: %+v", ev)
	}
}

func TestCreateEvaluationIsIdempotent(t *testing.T) {
	pool := testutil.NewDatabase(t)
	s := NewStore(pool)
	ctx := context.Background()

	first, created, err := s.CreateEvaluation(ctx, newEval("dup"))
	if err != nil || !created {
		t.Fatal(created, err)
	}
	second, created, err := s.CreateEvaluation(ctx, newEval("dup"))
	if err != nil || created {
		t.Fatalf("replay: created=%v err=%v", created, err)
	}
	if second.ID != first.ID || !second.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("replay returned %+v, want %+v", second, first)
	}
	if n := outboxCount(t, pool, TopicEvaluationRequested); n != 1 {
		t.Fatalf("outbox rows = %d, want 1", n)
	}

	changed := newEval("dup")
	changed.Amount = "45000.01"
	if _, _, err := s.CreateEvaluation(ctx, changed); !errors.Is(err, ErrIdempotencyMismatch) {
		t.Fatalf("err = %v, want ErrIdempotencyMismatch", err)
	}
}

func TestCreateEvaluationConcurrentSameKey(t *testing.T) {
	pool := testutil.NewDatabase(t)
	s := NewStore(pool)

	var createdCount atomic.Int64
	ids := make(chan string, 30)
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sum, created, err := s.CreateEvaluation(context.Background(), newEval("race"))
			if err != nil {
				t.Error(err)
				return
			}
			if created {
				createdCount.Add(1)
			}
			ids <- sum.ID
		}()
	}
	wg.Wait()
	close(ids)

	if createdCount.Load() != 1 {
		t.Fatalf("created %d times, want exactly 1", createdCount.Load())
	}
	seen := map[string]bool{}
	for id := range ids {
		seen[id] = true
	}
	if len(seen) != 1 {
		t.Fatalf("callers saw %d distinct workflow ids", len(seen))
	}
	if n := outboxCount(t, pool, TopicEvaluationRequested); n != 1 {
		t.Fatalf("outbox rows = %d, want 1", n)
	}
}

func setStatus(t *testing.T, pool *pgxpool.Pool, id, status string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `UPDATE compliance_workflows SET status = $2 WHERE id = $1`, id, status); err != nil {
		t.Fatal(err)
	}
}

func TestDecideApproveWritesAuditEvent(t *testing.T) {
	pool := testutil.NewDatabase(t)
	s := NewStore(pool)
	ctx := context.Background()

	sum, _, _ := s.CreateEvaluation(ctx, newEval("decide-1"))
	setStatus(t, pool, sum.ID, StatusRequiresHITL)

	res, err := s.Decide(ctx, DecideParams{WorkflowID: sum.ID, ReviewerID: "COMPLIANCE-OFFICER-01", Decision: DecisionApprove, ReviewNotes: "Verified invoice"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != StatusHITLApproved || res.Version != 2 {
		t.Fatalf("result = %+v", res)
	}

	wf, _ := s.Get(ctx, sum.ID)
	if wf.Status != StatusHITLApproved || wf.Version != 2 || wf.ReviewerID == nil || *wf.ReviewerID != "COMPLIANCE-OFFICER-01" ||
		wf.ReviewNotes == nil || *wf.ReviewNotes != "Verified invoice" {
		t.Fatalf("workflow = %+v", wf)
	}

	var payload []byte
	if err := pool.QueryRow(ctx, `SELECT payload FROM outbox_events WHERE aggregate_id = $1 AND topic = $2`, sum.ID, TopicAuditLog).Scan(&payload); err != nil {
		t.Fatalf("audit outbox row: %v", err)
	}
	var ev AuditEvent
	_ = json.Unmarshal(payload, &ev)
	if ev.FromStatus != StatusRequiresHITL || ev.ToStatus != StatusHITLApproved || ev.ActorID != "COMPLIANCE-OFFICER-01" || ev.Version != 2 {
		t.Fatalf("audit event = %+v", ev)
	}
}

func TestDecideRejectAndGuards(t *testing.T) {
	pool := testutil.NewDatabase(t)
	s := NewStore(pool)
	ctx := context.Background()

	if _, err := s.Decide(ctx, DecideParams{WorkflowID: uuid.NewString(), ReviewerID: "r", Decision: DecisionApprove}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown workflow: %v", err)
	}

	sum, _, _ := s.CreateEvaluation(ctx, newEval("guards"))
	var stateErr *InvalidStateError
	if _, err := s.Decide(ctx, DecideParams{WorkflowID: sum.ID, ReviewerID: "r", Decision: DecisionApprove}); !errors.As(err, &stateErr) || stateErr.Current != StatusPendingAgentReview {
		t.Fatalf("pending workflow: %v", err)
	}

	setStatus(t, pool, sum.ID, StatusRequiresHITL)
	stale := 7
	if _, err := s.Decide(ctx, DecideParams{WorkflowID: sum.ID, ReviewerID: "r", Decision: DecisionReject, ExpectedVersion: &stale}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale version: %v", err)
	}
	if n := outboxCount(t, pool, TopicAuditLog); n != 0 {
		t.Fatalf("failed decisions must not emit audit events, got %d", n)
	}

	cur := 1
	res, err := s.Decide(ctx, DecideParams{WorkflowID: sum.ID, ReviewerID: "r", Decision: DecisionReject, ExpectedVersion: &cur})
	if err != nil || res.Status != StatusHITLRejected {
		t.Fatalf("reject: %+v %v", res, err)
	}
	if _, err := s.Decide(ctx, DecideParams{WorkflowID: sum.ID, ReviewerID: "r", Decision: DecisionApprove}); !errors.As(err, &stateErr) || stateErr.Current != StatusHITLRejected {
		t.Fatalf("second decision: %v", err)
	}
}

func TestConcurrentDecideExactlyOneWins(t *testing.T) {
	pool := testutil.NewDatabase(t)
	s := NewStore(pool)
	ctx := context.Background()

	sum, _, _ := s.CreateEvaluation(ctx, newEval("concurrent-decide"))
	setStatus(t, pool, sum.ID, StatusRequiresHITL)

	var wins atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			decision := DecisionApprove
			if i%2 == 0 {
				decision = DecisionReject
			}
			_, err := s.Decide(ctx, DecideParams{WorkflowID: sum.ID, ReviewerID: "r", Decision: decision})
			var stateErr *InvalidStateError
			switch {
			case err == nil:
				wins.Add(1)
			case errors.Is(err, ErrVersionConflict), errors.As(err, &stateErr):
			default:
				t.Error(err)
			}
		}()
	}
	wg.Wait()

	if wins.Load() != 1 {
		t.Fatalf("%d decisions succeeded, want exactly 1", wins.Load())
	}
	if n := outboxCount(t, pool, TopicAuditLog); n != 1 {
		t.Fatalf("audit events = %d, want 1", n)
	}
}

func TestNormalizeAmount(t *testing.T) {
	ok := map[string]string{"45000": "45000.00", "45000.5": "45000.50", "0.01": "0.01", "45000.00": "45000.00"}
	for in, want := range ok {
		if got, err := NormalizeAmount(in); err != nil || got != want {
			t.Errorf("NormalizeAmount(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, in := range []string{"", "0", "0.00", "-5", "1e5", "1.234", "abc", "12345678901234567", "1,000"} {
		if _, err := NormalizeAmount(in); err == nil {
			t.Errorf("NormalizeAmount(%q) should fail", in)
		}
	}
}

func TestApplyAgentResultThresholdsAndAudit(t *testing.T) {
	pool := testutil.NewDatabase(t)
	s := NewStore(pool)
	ctx := context.Background()

	cases := []struct {
		milli int
		want  string
	}{
		{0, StatusAutoApproved}, {499, StatusAutoApproved},
		{500, StatusRequiresHITL}, {720, StatusRequiresHITL}, {850, StatusRequiresHITL},
		{851, StatusAutoRejected}, {1000, StatusAutoRejected},
	}
	for i, c := range cases {
		sum, _, err := s.CreateEvaluation(ctx, newEval(fmt.Sprintf("agent-%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		res, err := s.ApplyAgentResult(ctx, AgentResult{
			WorkflowID: sum.ID, RiskScoreMilli: c.milli,
			AgentReasoning: json.RawMessage(`{"flags":["X"],"llm":{"model_used":"m"}}`),
		})
		if err != nil || !res.Applied || res.ToStatus != c.want || res.Version != 2 {
			t.Fatalf("score %d: res=%+v err=%v, want %s", c.milli, res, err, c.want)
		}

		wf, _ := s.Get(ctx, sum.ID)
		wantScore := fmt.Sprintf("%d.%03d", c.milli/1000, c.milli%1000)
		if wf.Status != c.want || wf.Version != 2 || wf.RiskScore == nil || wf.RiskScore.String() != wantScore {
			t.Fatalf("score %d: workflow = %+v risk=%v", c.milli, wf, wf.RiskScore)
		}
		if string(wf.AgentReasoning) != `{"llm": {"model_used": "m"}, "flags": ["X"]}` {
			t.Fatalf("agent_reasoning = %s", wf.AgentReasoning)
		}
	}

	var n int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE topic = $1 AND payload->>'trigger' = 'AGENT_EVALUATION'`, TopicAuditLog).Scan(&n)
	if n != len(cases) {
		t.Fatalf("audit events = %d, want %d", n, len(cases))
	}
}

func TestApplyAgentResultIsIdempotentAndGuarded(t *testing.T) {
	pool := testutil.NewDatabase(t)
	s := NewStore(pool)
	ctx := context.Background()

	if _, err := s.ApplyAgentResult(ctx, AgentResult{WorkflowID: uuid.NewString(), RiskScoreMilli: 100, AgentReasoning: json.RawMessage(`{}`)}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown workflow: %v", err)
	}

	sum, _, _ := s.CreateEvaluation(ctx, newEval("idem-agent"))
	first, err := s.ApplyAgentResult(ctx, AgentResult{WorkflowID: sum.ID, RiskScoreMilli: 720, AgentReasoning: json.RawMessage(`{}`)})
	if err != nil || !first.Applied {
		t.Fatalf("first: %+v %v", first, err)
	}

	// redelivery with a different score must not overwrite the first verdict
	again, err := s.ApplyAgentResult(ctx, AgentResult{WorkflowID: sum.ID, RiskScoreMilli: 100, AgentReasoning: json.RawMessage(`{}`)})
	if err != nil || again.Applied || again.FromStatus != StatusRequiresHITL {
		t.Fatalf("redelivery: %+v %v", again, err)
	}
	wf, _ := s.Get(ctx, sum.ID)
	if wf.Status != StatusRequiresHITL || wf.Version != 2 || wf.RiskScore.String() != "0.720" {
		t.Fatalf("workflow changed by duplicate: %+v", wf)
	}
	var n int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE topic = $1`, TopicAuditLog).Scan(&n)
	if n != 1 {
		t.Fatalf("audit events = %d, want 1", n)
	}

	// a HITL decision made after the agent verdict is never clobbered by a late duplicate
	if _, err := s.Decide(ctx, DecideParams{WorkflowID: sum.ID, ReviewerID: "r", Decision: DecisionApprove}); err != nil {
		t.Fatal(err)
	}
	late, _ := s.ApplyAgentResult(ctx, AgentResult{WorkflowID: sum.ID, RiskScoreMilli: 900, AgentReasoning: json.RawMessage(`{}`)})
	if late.Applied {
		t.Fatal("late duplicate must not apply")
	}
}

func TestApplyAgentResultConcurrentDuplicates(t *testing.T) {
	pool := testutil.NewDatabase(t)
	s := NewStore(pool)
	ctx := context.Background()
	sum, _, _ := s.CreateEvaluation(ctx, newEval("concurrent-agent"))

	var applied atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := s.ApplyAgentResult(ctx, AgentResult{WorkflowID: sum.ID, RiskScoreMilli: 600, AgentReasoning: json.RawMessage(`{}`)})
			switch {
			case err == nil && res.Applied:
				applied.Add(1)
			case err == nil, errors.Is(err, ErrVersionConflict):
			default:
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if applied.Load() != 1 {
		t.Fatalf("applied %d times, want exactly 1", applied.Load())
	}
}

func TestParseAgentResult(t *testing.T) {
	id := uuid.NewString()
	good := []struct {
		score string
		milli int
	}{{"0.72", 720}, {"0", 0}, {"1", 1000}, {"0.8504", 850}, {`0.5`, 500}}
	for _, c := range good {
		r, err := ParseAgentResult(AgentCompletedEvent{WorkflowID: id, RiskScore: json.Number(c.score)})
		if err != nil || r.RiskScoreMilli != c.milli || string(r.AgentReasoning) != "{}" {
			t.Errorf("score %s: %+v %v", c.score, r, err)
		}
	}
	bad := []AgentCompletedEvent{
		{WorkflowID: "nope", RiskScore: "0.5"},
		{WorkflowID: id, RiskScore: ""},
		{WorkflowID: id, RiskScore: "1.2"},
		{WorkflowID: id, RiskScore: "-0.1"},
		{WorkflowID: id, RiskScore: "0.5", AgentReasoning: json.RawMessage(`{bad`)},
	}
	for i, ev := range bad {
		if _, err := ParseAgentResult(ev); !errors.Is(err, ErrInvalidAgentResult) {
			t.Errorf("case %d: err = %v", i, err)
		}
	}
	if StatusForRiskScore(499) != StatusAutoApproved || StatusForRiskScore(500) != StatusRequiresHITL ||
		StatusForRiskScore(850) != StatusRequiresHITL || StatusForRiskScore(851) != StatusAutoRejected {
		t.Fatal("threshold boundaries wrong")
	}
}
