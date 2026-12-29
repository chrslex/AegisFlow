package agentresults

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Config struct {
	Brokers  []string
	Group    string
	Topic    string
	Workers  int
	MaxBatch int
}

type Consumer struct {
	client  *kgo.Client
	handler *Handler
	log     *slog.Logger
	cfg     Config
}

// NewConsumer joins a consumer group on the agent-results topic. Offsets are
// committed manually, only after every message of a polled batch has been
// handled, so a crash replays (idempotently) rather than loses results.
func NewConsumer(h *Handler, log *slog.Logger, cfg Config) (*Consumer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID("aegis-gateway-agent-results"),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}
	return &Consumer{client: cl, handler: h, log: log, cfg: cfg}, nil
}

func (c *Consumer) Close() { c.client.Close() }

// Run polls until ctx is cancelled. Messages of one batch are handled by a
// worker pool: results for different workflows are independent, and
// duplicates for the same workflow are made harmless by the status guard.
func (c *Consumer) Run(ctx context.Context) {
	for ctx.Err() == nil {
		fetches := c.client.PollRecords(ctx, c.cfg.MaxBatch)
		if fetches.IsClientClosed() {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if ctx.Err() == nil {
				c.log.Error("kafka fetch error", "topic", topic, "partition", partition, "error", err)
			}
		})

		records := fetches.Records()
		if len(records) == 0 {
			continue
		}
		if !c.processBatch(ctx, records) {
			return // shutting down mid-batch: leave offsets uncommitted
		}

		commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		if err := c.client.CommitRecords(commitCtx, records...); err != nil {
			c.log.Error("offset commit failed; batch may be re-processed", "error", err)
		}
		cancel()
	}
}

func (c *Consumer) processBatch(ctx context.Context, records []*kgo.Record) bool {
	jobs := make(chan *kgo.Record)
	var wg sync.WaitGroup
	var mu sync.Mutex
	complete := true

	for i := 0; i < c.cfg.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for rec := range jobs {
				if !c.handleWithRetry(ctx, rec) {
					mu.Lock()
					complete = false
					mu.Unlock()
				}
			}
		}()
	}
	for _, rec := range records {
		jobs <- rec
	}
	close(jobs)
	wg.Wait()
	return complete
}

// handleWithRetry retries transient failures with capped exponential backoff.
// It returns false only if ctx was cancelled before the message was handled.
func (c *Consumer) handleWithRetry(ctx context.Context, rec *kgo.Record) bool {
	backoff := 200 * time.Millisecond
	for {
		err := c.handler.Handle(context.WithoutCancel(ctx), rec.Value)
		if err == nil {
			return true
		}
		c.log.Warn("agent result handling failed; retrying", "partition", rec.Partition, "offset", rec.Offset, "error", err)

		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return false
		case <-t.C:
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}
