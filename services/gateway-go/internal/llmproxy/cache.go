package llmproxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type CacheEntry struct {
	Output      json.RawMessage
	Model       string
	TokensSaved int
	Similarity  float64
}

type NewCacheEntry struct {
	PromptHash  string
	PromptText  string
	Embedding   []float32
	Output      json.RawMessage
	Model       string
	TokensSaved int
}

type Cache interface {
	// Lookup returns the nearest entry whose cosine similarity meets the
	// threshold, or nil when nothing is close enough.
	Lookup(ctx context.Context, embedding []float32) (*CacheEntry, error)
	// Store persists an entry without blocking the request path.
	Store(entry NewCacheEntry)
}

type PGCache struct {
	pool      *pgxpool.Pool
	threshold float64
	timeout   time.Duration
	log       *slog.Logger

	queue chan NewCacheEntry
	wg    sync.WaitGroup
}

func NewPGCache(pool *pgxpool.Pool, threshold float64, timeout time.Duration, workers, queueSize int, log *slog.Logger) *PGCache {
	c := &PGCache{
		pool:      pool,
		threshold: threshold,
		timeout:   timeout,
		log:       log,
		queue:     make(chan NewCacheEntry, queueSize),
	}
	for i := 0; i < workers; i++ {
		c.wg.Add(1)
		go c.worker()
	}
	return c
}

// Lookup orders by cosine distance so the HNSW index is used, then applies
// the similarity threshold in Go (a WHERE on similarity would force a seq scan).
func (c *PGCache) Lookup(ctx context.Context, embedding []float32) (*CacheEntry, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	const q = `
SELECT response_json, model_used, tokens_saved, 1 - (embedding <=> $1::vector) AS similarity
FROM llm_semantic_cache
ORDER BY embedding <=> $1::vector
LIMIT 1`

	var e CacheEntry
	err := c.pool.QueryRow(ctx, q, vectorLiteral(embedding)).Scan(&e.Output, &e.Model, &e.TokensSaved, &e.Similarity)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("semantic cache lookup: %w", err)
	}
	if e.Similarity < c.threshold {
		return nil, nil
	}
	return &e, nil
}

// Store enqueues the write; when the queue is full the entry is dropped since
// caching is best-effort and must never add latency or unbounded memory.
func (c *PGCache) Store(entry NewCacheEntry) {
	select {
	case c.queue <- entry:
	default:
		c.log.Warn("semantic cache write queue full; dropping entry")
	}
}

func (c *PGCache) worker() {
	defer c.wg.Done()
	for entry := range c.queue {
		if err := c.insert(context.Background(), entry); err != nil {
			c.log.Warn("semantic cache write failed", "error", err)
		}
	}
}

func (c *PGCache) insert(ctx context.Context, e NewCacheEntry) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout*4)
	defer cancel()

	const q = `
INSERT INTO llm_semantic_cache (id, prompt_hash, prompt_text, embedding, response_json, model_used, tokens_saved)
VALUES ($1, $2, $3, $4::vector, $5, $6, $7)`
	_, err := c.pool.Exec(ctx, q, uuid.New(), e.PromptHash, e.PromptText, vectorLiteral(e.Embedding), []byte(e.Output), e.Model, e.TokensSaved)
	return err
}

// Close drains pending writes. Call after the HTTP server has stopped.
func (c *PGCache) Close() {
	close(c.queue)
	c.wg.Wait()
}

func vectorLiteral(v []float32) string {
	var sb strings.Builder
	sb.Grow(len(v) * 12)
	sb.WriteByte('[')
	buf := make([]byte, 0, 24)
	for i, f := range v {
		if i > 0 {
			sb.WriteByte(',')
		}
		buf = strconv.AppendFloat(buf[:0], float64(f), 'g', -1, 32)
		sb.Write(buf)
	}
	sb.WriteByte(']')
	return sb.String()
}
