package agentresults

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/aegisflow/gateway-go/internal/metrics"
	"github.com/aegisflow/gateway-go/internal/workflow"
)

type fakeApplier struct {
	results []error
	res     *workflow.ApplyResult
	calls   int
	got     workflow.AgentResult
}

func (f *fakeApplier) ApplyAgentResult(_ context.Context, r workflow.AgentResult) (*workflow.ApplyResult, error) {
	f.got = r
	var err error
	if f.calls < len(f.results) {
		err = f.results[f.calls]
	}
	f.calls++
	if err != nil {
		return nil, err
	}
	return f.res, nil
}

func newHandler(f *fakeApplier) (*Handler, *metrics.Metrics) {
	m := metrics.New()
	return NewHandler(f, m, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Second), m
}

const validMsg = `{"event_id":"e1","event_type":"tx.agent.completed","workflow_id":"550e8400-e29b-41d4-a716-446655440000","risk_score":0.72,"agent_reasoning":{"flags":["A"]},"extra_field":true}`

func TestHandleApplies(t *testing.T) {
	f := &fakeApplier{res: &workflow.ApplyResult{Applied: true, FromStatus: "PENDING_AGENT_REVIEW", ToStatus: "REQUIRES_HITL_APPROVAL", Version: 2}}
	h, m := newHandler(f)

	if err := h.Handle(context.Background(), []byte(validMsg)); err != nil {
		t.Fatal(err)
	}
	if f.got.RiskScoreMilli != 720 || string(f.got.AgentReasoning) != `{"flags":["A"]}` {
		t.Fatalf("applied %+v", f.got)
	}
	if got := testutil.ToFloat64(m.WorkflowTransitions.WithLabelValues("PENDING_AGENT_REVIEW", "REQUIRES_HITL_APPROVAL")); got != 1 {
		t.Fatalf("transition metric = %v", got)
	}
}

func TestHandleDuplicateDoesNotCountTransition(t *testing.T) {
	f := &fakeApplier{res: &workflow.ApplyResult{Applied: false, FromStatus: "AUTO_APPROVED", ToStatus: "AUTO_APPROVED"}}
	h, m := newHandler(f)
	if err := h.Handle(context.Background(), []byte(validMsg)); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(m.WorkflowTransitions.WithLabelValues("AUTO_APPROVED", "AUTO_APPROVED")); got != 0 {
		t.Fatalf("duplicate counted as transition: %v", got)
	}
}

func TestHandlePermanentFailuresAreDropped(t *testing.T) {
	for name, msg := range map[string]string{
		"malformed json": `{`,
		"bad score":      `{"workflow_id":"550e8400-e29b-41d4-a716-446655440000","risk_score":7}`,
		"bad id":         `{"workflow_id":"x","risk_score":0.1}`,
	} {
		f := &fakeApplier{}
		h, _ := newHandler(f)
		if err := h.Handle(context.Background(), []byte(msg)); err != nil || f.calls != 0 {
			t.Errorf("%s: err=%v calls=%d (must be dropped without touching the store)", name, err, f.calls)
		}
	}

	f := &fakeApplier{results: []error{workflow.ErrNotFound}}
	h, _ := newHandler(f)
	if err := h.Handle(context.Background(), []byte(validMsg)); err != nil {
		t.Fatalf("unknown workflow must be dropped, got %v", err)
	}
}

func TestHandleRetriesVersionConflictThenSucceeds(t *testing.T) {
	f := &fakeApplier{
		results: []error{workflow.ErrVersionConflict, workflow.ErrVersionConflict},
		res:     &workflow.ApplyResult{Applied: true, FromStatus: "PENDING_AGENT_REVIEW", ToStatus: "AUTO_APPROVED", Version: 2},
	}
	h, _ := newHandler(f)
	if err := h.Handle(context.Background(), []byte(validMsg)); err != nil || f.calls != 3 {
		t.Fatalf("err=%v calls=%d", err, f.calls)
	}
}

func TestHandleTransientErrorsAreReturned(t *testing.T) {
	boom := errors.New("connection refused")
	f := &fakeApplier{results: []error{boom}}
	h, _ := newHandler(f)
	if err := h.Handle(context.Background(), []byte(validMsg)); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want transient error surfaced for retry", err)
	}

	f = &fakeApplier{results: []error{workflow.ErrVersionConflict, workflow.ErrVersionConflict, workflow.ErrVersionConflict}}
	h, _ = newHandler(f)
	if err := h.Handle(context.Background(), []byte(validMsg)); !errors.Is(err, workflow.ErrVersionConflict) {
		t.Fatalf("persistent conflict must be surfaced, got %v", err)
	}
}
