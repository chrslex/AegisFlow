package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aegisflow/gateway-go/internal/metrics"
)

type Event struct {
	ID          int64
	AggregateID string
	Topic       string
	Payload     []byte
}

// Publisher publishes events and returns one error slot per event (nil on
// success), in the same order as the input.
type Publisher interface {
	Publish(ctx context.Context, events []Event) []error
}

type Config struct {
	BatchSize      int
	PollInterval   time.Duration
	PublishTimeout time.Duration
}

const maxBackoff = 5 * time.Second

type Relay struct {
	pool *pgxpool.Pool
	pub  Publisher
	m    *metrics.Metrics
	log  *slog.Logger
	cfg  Config
}

func NewRelay(pool *pgxpool.Pool, pub Publisher, m *metrics.Metrics, log *slog.Logger, cfg Config) *Relay {
	return &Relay{pool: pool, pub: pub, m: m, log: log, cfg: cfg}
}

// Run polls until ctx is cancelled. A batch that has started is always
// allowed to finish so shutdown never abandons events mid-publish.
func (r *Relay) Run(ctx context.Context) {
	backoff := r.cfg.PollInterval
	for ctx.Err() == nil {
		published, failed, err := r.ProcessBatch(context.WithoutCancel(ctx))

		wait := r.cfg.PollInterval
		switch {
		case err != nil:
			r.log.Error("outbox batch failed", "error", err)
			backoff = min(backoff*2, maxBackoff)
			wait = backoff
		case failed > 0:
			backoff = min(backoff*2, maxBackoff)
			wait = backoff
		default:
			backoff = r.cfg.PollInterval
			if published >= r.cfg.BatchSize {
				wait = 0 // backlog: keep draining
			}
		}

		if wait > 0 {
			t := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				t.Stop()
			case <-t.C:
			}
		}
	}
}

// ProcessBatch claims up to BatchSize pending events with FOR UPDATE SKIP
// LOCKED, publishes them and marks the successes PUBLISHED, all inside one
// transaction. Concurrent relays therefore never claim the same row.
//
// Delivery is at-least-once: if the process dies after Kafka acknowledged a
// record but before COMMIT, the event is published again. Consumers can
// de-duplicate on the "outbox-id" header or the payload's event_id.
func (r *Relay) ProcessBatch(ctx context.Context) (published, failed int, err error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.PublishTimeout+10*time.Second)
	defer cancel()

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	const claim = `
SELECT id, aggregate_id::text, topic, payload
FROM outbox_events
WHERE status = 'PENDING'
ORDER BY created_at, id
LIMIT $1
FOR UPDATE SKIP LOCKED`

	rows, err := tx.Query(ctx, claim, r.cfg.BatchSize)
	if err != nil {
		return 0, 0, fmt.Errorf("claim events: %w", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Event, error) {
		var e Event
		err := row.Scan(&e.ID, &e.AggregateID, &e.Topic, &e.Payload)
		return e, err
	})
	if err != nil {
		return 0, 0, fmt.Errorf("scan events: %w", err)
	}
	if len(events) == 0 {
		return 0, 0, nil
	}

	pubCtx, pubCancel := context.WithTimeout(ctx, r.cfg.PublishTimeout)
	results := r.pub.Publish(pubCtx, events)
	pubCancel()

	var okIDs, failedIDs []int64
	okByTopic := map[string]int{}
	for i, e := range events {
		if i < len(results) && results[i] == nil {
			okIDs = append(okIDs, e.ID)
			okByTopic[e.Topic]++
			continue
		}
		failedIDs = append(failedIDs, e.ID)
		var perr error = fmt.Errorf("no publish result")
		if i < len(results) {
			perr = results[i]
		}
		r.log.Warn("outbox publish failed", "outbox_id", e.ID, "topic", e.Topic, "error", perr)
	}

	if len(okIDs) > 0 {
		if _, err := tx.Exec(ctx, `UPDATE outbox_events SET status = 'PUBLISHED', published_at = NOW() WHERE id = ANY($1)`, okIDs); err != nil {
			return 0, 0, fmt.Errorf("mark published: %w", err)
		}
	}
	if len(failedIDs) > 0 {
		if _, err := tx.Exec(ctx, `UPDATE outbox_events SET retry_count = retry_count + 1 WHERE id = ANY($1)`, failedIDs); err != nil {
			return 0, 0, fmt.Errorf("record failures: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, 0, fmt.Errorf("commit (events may be re-published): %w", err)
	}

	for topic, n := range okByTopic {
		r.m.OutboxPublished.WithLabelValues(topic).Add(float64(n))
	}
	return len(okIDs), len(failedIDs), nil
}
