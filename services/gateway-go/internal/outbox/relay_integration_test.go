package outbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/aegisflow/gateway-go/internal/metrics"
	pgtest "github.com/aegisflow/gateway-go/internal/testutil"
)

type fakePublisher struct {
	mu        sync.Mutex
	published map[int64]int
	failIDs   map[int64]bool
	delay     time.Duration
}

func newFakePublisher() *fakePublisher {
	return &fakePublisher{published: map[int64]int{}, failIDs: map[int64]bool{}}
}

func (f *fakePublisher) Publish(_ context.Context, events []Event) []error {
	time.Sleep(f.delay)
	errs := make([]error, len(events))
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, e := range events {
		if f.failIDs[e.ID] {
			errs[i] = errors.New("broker unavailable")
			continue
		}
		f.published[e.ID]++
	}
	return errs
}

func seed(t *testing.T, pool *pgxpool.Pool, n int, topic string) []int64 {
	t.Helper()
	var ids []int64
	for i := 0; i < n; i++ {
		var id int64
		err := pool.QueryRow(context.Background(),
			`INSERT INTO outbox_events (aggregate_id, topic, payload) VALUES ($1, $2, $3) RETURNING id`,
			uuid.New(), topic, fmt.Sprintf(`{"n":%d}`, i)).Scan(&id)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	return ids
}

func newRelay(pool *pgxpool.Pool, pub Publisher, m *metrics.Metrics, batch int) *Relay {
	return NewRelay(pool, pub, m, slog.New(slog.NewTextHandler(io.Discard, nil)),
		Config{BatchSize: batch, PollInterval: 10 * time.Millisecond, PublishTimeout: 5 * time.Second})
}

func statusCounts(t *testing.T, pool *pgxpool.Pool) (pending, published int) {
	t.Helper()
	err := pool.QueryRow(context.Background(), `
SELECT count(*) FILTER (WHERE status = 'PENDING'), count(*) FILTER (WHERE status = 'PUBLISHED') FROM outbox_events`).Scan(&pending, &published)
	if err != nil {
		t.Fatal(err)
	}
	return
}

func TestProcessBatchPublishesAndMarksPublished(t *testing.T) {
	pool := pgtest.NewDatabase(t)
	m := metrics.New()
	pub := newFakePublisher()
	seed(t, pool, 5, "tx.evaluation.requested")
	seed(t, pool, 2, "audit.immutable.log")

	r := newRelay(pool, pub, m, 100)
	ok, failed, err := r.ProcessBatch(context.Background())
	if err != nil || ok != 7 || failed != 0 {
		t.Fatalf("ok=%d failed=%d err=%v", ok, failed, err)
	}
	if p, d := statusCounts(t, pool); p != 0 || d != 7 {
		t.Fatalf("pending=%d published=%d", p, d)
	}
	var withTimestamp int
	_ = pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL`).Scan(&withTimestamp)
	if withTimestamp != 7 {
		t.Fatalf("published_at set on %d rows", withTimestamp)
	}
	if got := testutil.ToFloat64(m.OutboxPublished.WithLabelValues("tx.evaluation.requested")); got != 5 {
		t.Fatalf("metric (evaluation) = %v", got)
	}
	if got := testutil.ToFloat64(m.OutboxPublished.WithLabelValues("audit.immutable.log")); got != 2 {
		t.Fatalf("metric (audit) = %v", got)
	}

	if ok, _, _ := r.ProcessBatch(context.Background()); ok != 0 {
		t.Fatalf("second batch published %d, want 0", ok)
	}
}

func TestProcessBatchRespectsBatchSizeAndOrder(t *testing.T) {
	pool := pgtest.NewDatabase(t)
	pub := newFakePublisher()
	ids := seed(t, pool, 10, "t")

	r := newRelay(pool, pub, metrics.New(), 4)
	ok, _, err := r.ProcessBatch(context.Background())
	if err != nil || ok != 4 {
		t.Fatalf("ok=%d err=%v", ok, err)
	}
	for _, id := range ids[:4] {
		if pub.published[id] != 1 {
			t.Fatalf("oldest events must go first; id %d published %d times", id, pub.published[id])
		}
	}
	if p, _ := statusCounts(t, pool); p != 6 {
		t.Fatalf("pending = %d, want 6", p)
	}
}

func TestFailedEventsStayPendingAndCountRetries(t *testing.T) {
	pool := pgtest.NewDatabase(t)
	m := metrics.New()
	pub := newFakePublisher()
	ids := seed(t, pool, 3, "t")
	pub.failIDs[ids[1]] = true

	r := newRelay(pool, pub, m, 100)
	ok, failed, err := r.ProcessBatch(context.Background())
	if err != nil || ok != 2 || failed != 1 {
		t.Fatalf("ok=%d failed=%d err=%v", ok, failed, err)
	}

	var status string
	var retries int
	_ = pool.QueryRow(context.Background(), `SELECT status, retry_count FROM outbox_events WHERE id = $1`, ids[1]).Scan(&status, &retries)
	if status != "PENDING" || retries != 1 {
		t.Fatalf("failed event: status=%s retries=%d", status, retries)
	}
	if got := testutil.ToFloat64(m.OutboxPublished.WithLabelValues("t")); got != 2 {
		t.Fatalf("published metric = %v, want 2", got)
	}

	// broker recovers: the stuck event is delivered on the next poll
	delete(pub.failIDs, ids[1])
	if ok, _, _ := r.ProcessBatch(context.Background()); ok != 1 {
		t.Fatalf("recovery batch published %d", ok)
	}
	if pub.published[ids[1]] != 1 || pub.published[ids[0]] != 1 {
		t.Fatalf("delivery counts: %v", pub.published)
	}
}

func TestConcurrentRelaysNeverDoublePublish(t *testing.T) {
	pool := pgtest.NewDatabase(t)
	pub := newFakePublisher()
	pub.delay = 5 * time.Millisecond // keep transactions overlapping so SKIP LOCKED is exercised
	const total = 600
	ids := seed(t, pool, total, "t")

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		r := newRelay(pool, pub, metrics.New(), 25)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				ok, _, err := r.ProcessBatch(context.Background())
				if err != nil {
					t.Error(err)
					return
				}
				if ok == 0 {
					return
				}
			}
		}()
	}
	wg.Wait()

	for _, id := range ids {
		if n := pub.published[id]; n != 1 {
			t.Fatalf("event %d published %d times, want exactly once", id, n)
		}
	}
	if p, d := statusCounts(t, pool); p != 0 || d != total {
		t.Fatalf("pending=%d published=%d", p, d)
	}
}

func TestRunDrainsAndStopsOnCancel(t *testing.T) {
	pool := pgtest.NewDatabase(t)
	pub := newFakePublisher()
	seed(t, pool, 30, "t")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	r := newRelay(pool, pub, metrics.New(), 10)
	go func() { r.Run(ctx); close(done) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, d := statusCounts(t, pool); d == 30 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, d := statusCounts(t, pool); d != 30 {
		t.Fatalf("published = %d, want 30", d)
	}

	seed(t, pool, 1, "t") // arrives while polling; must still be picked up
	time.Sleep(200 * time.Millisecond)
	if p, _ := statusCounts(t, pool); p != 0 {
		t.Fatalf("late event not published, pending=%d", p)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not stop after cancel")
	}
}
