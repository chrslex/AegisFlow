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

	"github.com/aegisflow/gateway-go/internal/idempotency"
	"github.com/aegisflow/gateway-go/internal/metrics"
	"github.com/aegisflow/gateway-go/internal/ratelimit"
	"github.com/aegisflow/gateway-go/internal/workflow"
)

const testWorkflowID = "550e8400-e29b-41d4-a716-446655440000"

type fakeStore struct {
	createIn      workflow.NewEvaluation
	createCalls   int
	createSum     workflow.Summary
	createCreated bool
	createErr     error

	getWF  *workflow.Workflow
	getErr error

	decideIn  workflow.DecideParams
	decideRes *workflow.DecideResult
	decideErr error
}

func (f *fakeStore) CreateEvaluation(_ context.Context, in workflow.NewEvaluation) (workflow.Summary, bool, error) {
	f.createIn = in
	f.createCalls++
	return f.createSum, f.createCreated, f.createErr
}
func (f *fakeStore) Get(context.Context, string) (*workflow.Workflow, error) {
	return f.getWF, f.getErr
}
func (f *fakeStore) Decide(_ context.Context, p workflow.DecideParams) (*workflow.DecideResult, error) {
	f.decideIn = p
	return f.decideRes, f.decideErr
}

type fakeIdem struct {
	state     idempotency.State
	id        string
	beginErr  error
	completed []string
	released  int
}

func (f *fakeIdem) Begin(context.Context, string) (idempotency.State, string, error) {
	return f.state, f.id, f.beginErr
}
func (f *fakeIdem) Complete(_ context.Context, _ string, id string) error {
	f.completed = append(f.completed, id)
	return nil
}
func (f *fakeIdem) Release(context.Context, string) error { f.released++; return nil }

type env struct {
	h     http.Handler
	store *fakeStore
	idem  *fakeIdem
	lim   *fakeLimiter
	m     *metrics.Metrics
}

func newEnv() *env {
	e := &env{
		store: &fakeStore{
			createSum:     workflow.Summary{ID: testWorkflowID, Status: workflow.StatusPendingAgentReview, CreatedAt: time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)},
			createCreated: true,
		},
		idem: &fakeIdem{state: idempotency.Acquired},
		lim:  &fakeLimiter{d: ratelimit.Decision{Allowed: true}},
		m:    metrics.New(),
	}
	e.h = NewHandler(Deps{
		Chat: &fakeChat{}, Limiter: e.lim, Metrics: e.m,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		Workflows: e.store, Idempotency: e.idem,
		RequestTimeout: time.Second, DBWriteTimeout: time.Second, RedisTimeout: time.Second,
		MaxPromptBytes: 1024, CompletionTokenReserve: 256,
	})
	return e
}

const validTx = `{"sender_id":"USR-99281","receiver_id":"MERCH-8812","corridor":"SG_ID","amount":45000.00,"currency":"SGD","remittance_notes":"Urgent invoice settlement"}`

func (e *env) do(method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)
	return rec
}

func (e *env) evaluate(body string, headers map[string]string) *httptest.ResponseRecorder {
	return e.do(http.MethodPost, "/api/v1/evaluate-transaction", body, headers)
}

func decode(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("body %q: %v", rec.Body, err)
	}
	return out
}

func TestEvaluateAccepted(t *testing.T) {
	e := newEnv()
	rec := e.evaluate(validTx, map[string]string{"X-Idempotency-Key": "abc-123", "X-Tenant-ID": "acme"})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body)
	}
	out := decode(t, rec)
	if out["workflow_id"] != testWorkflowID || out["status"] != "PENDING_AGENT_REVIEW" || out["idempotent_replay"] != false ||
		out["created_at"] != "2026-12-20T10:00:00Z" {
		t.Fatalf("body = %s", rec.Body)
	}
	in := e.store.createIn
	if in.IdempotencyKey != "abc-123" || in.TenantID != "acme" || in.Amount != "45000.00" || in.Corridor != "SG_ID" {
		t.Fatalf("store input = %+v", in)
	}
	if len(e.idem.completed) != 1 || e.idem.completed[0] != testWorkflowID || e.idem.released != 0 {
		t.Fatalf("idempotency bookkeeping: completed=%v released=%d", e.idem.completed, e.idem.released)
	}
	if got := testutil.ToFloat64(e.m.WorkflowTransitions.WithLabelValues("NEW", "PENDING_AGENT_REVIEW")); got != 1 {
		t.Fatalf("transition metric = %v", got)
	}
}

func TestEvaluateDefaultTenantIsRateLimited(t *testing.T) {
	e := newEnv()
	e.lim.d = ratelimit.Decision{Reason: ratelimit.ReasonRPM, RetryAfter: time.Second}

	rec := e.evaluate(validTx, map[string]string{"X-Idempotency-Key": "k"})
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("status = %d retry-after=%q", rec.Code, rec.Header().Get("Retry-After"))
	}
	if got := testutil.ToFloat64(e.m.RateLimitRejected.WithLabelValues("default-tenant", "rpm")); got != 1 {
		t.Fatalf("rejected metric for default-tenant = %v", got)
	}
	if e.store.createCalls != 0 {
		t.Fatal("rate-limited request must not reach the store")
	}
}

func TestEvaluateValidation(t *testing.T) {
	e := newEnv()
	key := map[string]string{"X-Idempotency-Key": "k"}
	body := func(mod string) string { return strings.Replace(validTx, mod, "", 1) }

	cases := map[string]struct {
		body    string
		headers map[string]string
	}{
		"missing key":     {validTx, nil},
		"key with space":  {validTx, map[string]string{"X-Idempotency-Key": "a b"}},
		"key too long":    {validTx, map[string]string{"X-Idempotency-Key": strings.Repeat("k", 129)}},
		"bad json":        {`{`, key},
		"string amount":   {strings.Replace(validTx, `45000.00`, `"abc"`, 1), key},
		"no sender":       {body(`"sender_id":"USR-99281",`), key},
		"lowercase ccy":   {strings.Replace(validTx, `SGD`, `sgd`, 1), key},
		"bad corridor":    {strings.Replace(validTx, `SG_ID`, `sg id`, 1), key},
		"zero amount":     {strings.Replace(validTx, `45000.00`, `0`, 1), key},
		"negative amount": {strings.Replace(validTx, `45000.00`, `-1`, 1), key},
		"3 decimals":      {strings.Replace(validTx, `45000.00`, `1.005`, 1), key},
		"exponent amount": {strings.Replace(validTx, `45000.00`, `1e3`, 1), key},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if rec := e.evaluate(c.body, c.headers); rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (%s)", rec.Code, rec.Body)
			}
		})
	}
	if e.store.createCalls != 0 {
		t.Fatal("invalid requests must not reach the store")
	}
}

func TestEvaluateInProgressReturns409(t *testing.T) {
	e := newEnv()
	e.idem.state = idempotency.InProgress

	rec := e.evaluate(validTx, map[string]string{"X-Idempotency-Key": "k"})
	if rec.Code != http.StatusConflict || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("status = %d", rec.Code)
	}
	if e.store.createCalls != 0 {
		t.Fatal("in-flight duplicate must not reach the store")
	}
}

func TestEvaluateReplayFromRedisEntry(t *testing.T) {
	e := newEnv()
	e.idem.state, e.idem.id = idempotency.Completed, testWorkflowID
	e.store.getWF = &workflow.Workflow{
		ID: testWorkflowID, Status: workflow.StatusRequiresHITL, SenderID: "USR-99281", ReceiverID: "MERCH-8812",
		Corridor: "SG_ID", Amount: "45000.00", Currency: "SGD", RemittanceNotes: "Urgent invoice settlement",
		CreatedAt: time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC),
	}

	rec := e.evaluate(validTx, map[string]string{"X-Idempotency-Key": "k"})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d", rec.Code)
	}
	out := decode(t, rec)
	if out["idempotent_replay"] != true || out["status"] != "REQUIRES_HITL_APPROVAL" || out["workflow_id"] != testWorkflowID {
		t.Fatalf("body = %s", rec.Body)
	}
	if e.store.createCalls != 0 {
		t.Fatal("replay must not insert")
	}

	// same key, different payload
	rec = e.evaluate(strings.Replace(validTx, "45000.00", "99.00", 1), map[string]string{"X-Idempotency-Key": "k"})
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("mismatch status = %d", rec.Code)
	}
}

func TestEvaluateStaleRedisEntryFallsThroughToCreate(t *testing.T) {
	e := newEnv()
	e.idem.state, e.idem.id = idempotency.Completed, testWorkflowID
	e.store.getErr = workflow.ErrNotFound

	rec := e.evaluate(validTx, map[string]string{"X-Idempotency-Key": "k"})
	if rec.Code != http.StatusAccepted || e.store.createCalls != 1 {
		t.Fatalf("status=%d createCalls=%d", rec.Code, e.store.createCalls)
	}
}

func TestEvaluateRedisDownFallsBackToDatabase(t *testing.T) {
	e := newEnv()
	e.idem.beginErr = errors.New("redis down")
	e.store.createCreated = false // DB constraint reports an existing row

	rec := e.evaluate(validTx, map[string]string{"X-Idempotency-Key": "k"})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d", rec.Code)
	}
	if decode(t, rec)["idempotent_replay"] != true {
		t.Fatalf("DB-detected duplicate must be flagged as replay: %s", rec.Body)
	}
	if len(e.idem.completed) != 0 {
		t.Fatal("must not write to a failing idempotency store")
	}
}

func TestEvaluateStoreErrors(t *testing.T) {
	cases := map[string]struct {
		err  error
		want int
	}{
		"mismatch": {workflow.ErrIdempotencyMismatch, http.StatusUnprocessableEntity},
		"timeout":  {context.DeadlineExceeded, http.StatusGatewayTimeout},
		"db":       {errors.New("connection refused"), http.StatusInternalServerError},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			e := newEnv()
			e.store.createErr = c.err
			rec := e.evaluate(validTx, map[string]string{"X-Idempotency-Key": "k"})
			if rec.Code != c.want {
				t.Fatalf("status = %d, want %d", rec.Code, c.want)
			}
			if e.idem.released != 1 {
				t.Fatalf("lock must be released on failure so the client can retry (released=%d)", e.idem.released)
			}
			if len(e.idem.completed) != 0 {
				t.Fatal("failed request must not be recorded as complete")
			}
		})
	}
}

func TestDecide(t *testing.T) {
	path := "/api/v1/workflows/" + testWorkflowID + "/decide"
	body := `{"reviewer_id":"COMPLIANCE-OFFICER-01","decision":"APPROVE","review_notes":"Verified supporting commercial invoice and KYC documents."}`

	t.Run("success", func(t *testing.T) {
		e := newEnv()
		e.store.decideRes = &workflow.DecideResult{WorkflowID: testWorkflowID, Status: workflow.StatusHITLApproved, Version: 3, ReviewerID: "COMPLIANCE-OFFICER-01", DecidedAt: time.Now()}

		rec := e.do(http.MethodPost, path, body, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d body=%s", rec.Code, rec.Body)
		}
		out := decode(t, rec)
		if out["status"] != "HITL_APPROVED" || out["version"] != float64(3) {
			t.Fatalf("body = %s", rec.Body)
		}
		p := e.store.decideIn
		if p.WorkflowID != testWorkflowID || p.Decision != "APPROVE" || p.ReviewerID != "COMPLIANCE-OFFICER-01" || p.ExpectedVersion != nil {
			t.Fatalf("params = %+v", p)
		}
		if got := testutil.ToFloat64(e.m.WorkflowTransitions.WithLabelValues("REQUIRES_HITL_APPROVAL", "HITL_APPROVED")); got != 1 {
			t.Fatalf("transition metric = %v", got)
		}
	})

	t.Run("expected_version forwarded", func(t *testing.T) {
		e := newEnv()
		e.store.decideRes = &workflow.DecideResult{Status: workflow.StatusHITLRejected}
		rec := e.do(http.MethodPost, path, `{"reviewer_id":"r","decision":"REJECT","expected_version":4}`, nil)
		if rec.Code != http.StatusOK || e.store.decideIn.ExpectedVersion == nil || *e.store.decideIn.ExpectedVersion != 4 {
			t.Fatalf("status=%d params=%+v", rec.Code, e.store.decideIn)
		}
	})

	t.Run("errors", func(t *testing.T) {
		cases := map[string]struct {
			err  error
			want int
		}{
			"not found":     {workflow.ErrNotFound, http.StatusNotFound},
			"wrong state":   {&workflow.InvalidStateError{Current: "AUTO_APPROVED"}, http.StatusConflict},
			"stale version": {workflow.ErrVersionConflict, http.StatusConflict},
			"timeout":       {context.DeadlineExceeded, http.StatusGatewayTimeout},
			"db":            {errors.New("boom"), http.StatusInternalServerError},
		}
		for name, c := range cases {
			e := newEnv()
			e.store.decideErr = c.err
			rec := e.do(http.MethodPost, path, body, nil)
			if rec.Code != c.want {
				t.Errorf("%s: status = %d, want %d", name, rec.Code, c.want)
			}
			if name == "wrong state" && decode(t, rec)["current_status"] != "AUTO_APPROVED" {
				t.Errorf("wrong state body = %s", rec.Body)
			}
		}
	})

	t.Run("validation", func(t *testing.T) {
		e := newEnv()
		bad := map[string]string{
			"bad json":     `{`,
			"no reviewer":  `{"decision":"APPROVE"}`,
			"bad decision": `{"reviewer_id":"r","decision":"MAYBE"}`,
			"lowercase":    `{"reviewer_id":"r","decision":"approve"}`,
			"bad version":  `{"reviewer_id":"r","decision":"APPROVE","expected_version":0}`,
		}
		for name, b := range bad {
			if rec := e.do(http.MethodPost, path, b, nil); rec.Code != http.StatusBadRequest {
				t.Errorf("%s: status = %d", name, rec.Code)
			}
		}
		if rec := e.do(http.MethodPost, "/api/v1/workflows/not-a-uuid/decide", body, nil); rec.Code != http.StatusBadRequest {
			t.Errorf("bad id: status = %d", rec.Code)
		}
	})
}

func TestGetWorkflow(t *testing.T) {
	e := newEnv()
	score := json.Number("0.720")
	e.store.getWF = &workflow.Workflow{
		ID: testWorkflowID, Amount: "45000.00", Status: workflow.StatusRequiresHITL, RiskScore: &score,
		AgentReasoning: json.RawMessage(`{"flags":["STRUCTURING_SUSPICION"]}`), Version: 2,
	}
	rec := e.do(http.MethodGet, "/api/v1/workflows/"+testWorkflowID, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	raw := rec.Body.String()
	for _, want := range []string{`"amount":45000.00`, `"risk_score":0.720`, `"version":2`, `"agent_reasoning":{"flags":["STRUCTURING_SUSPICION"]}`} {
		if !strings.Contains(raw, want) {
			t.Errorf("body missing %s: %s", want, raw)
		}
	}

	e.store.getErr = workflow.ErrNotFound
	if rec := e.do(http.MethodGet, "/api/v1/workflows/"+testWorkflowID, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("not found status = %d", rec.Code)
	}
	if rec := e.do(http.MethodGet, "/api/v1/workflows/xyz", "", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad id status = %d", rec.Code)
	}
}
