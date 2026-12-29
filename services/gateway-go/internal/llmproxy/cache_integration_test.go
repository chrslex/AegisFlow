package llmproxy

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Runs against a real pgvector database when TEST_DATABASE_URL is set, e.g.
//
//	TEST_DATABASE_URL=postgres://aegis:aegis_secret@localhost:5432/aegisflow go test ./internal/llmproxy
func TestPGCacheSimilarityThreshold(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	cache := NewPGCache(pool, 0.92, 2*time.Second, 1, 8, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer cache.Close()

	if _, err := pool.Exec(ctx, "DELETE FROM llm_semantic_cache WHERE prompt_hash = 'test-pgcache'"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, "DELETE FROM llm_semantic_cache WHERE prompt_hash = 'test-pgcache'")
	})

	mock := NewMock(0, 0)
	base := "Evaluate AML risk corridor SG_ID amount 45000 SGD urgent invoice split partial payment offshore consulting"
	emb, _ := mock.Embed(ctx, base)
	err = cache.insert(ctx, NewCacheEntry{
		PromptHash: "test-pgcache", PromptText: base, Embedding: emb,
		Output: []byte(`{"risk_score":0.72}`), Model: "m", TokensSaved: 99,
	})
	if err != nil {
		t.Fatal(err)
	}

	hit, err := cache.Lookup(ctx, emb)
	if err != nil || hit == nil {
		t.Fatalf("exact match: hit=%v err=%v", hit, err)
	}
	if hit.Similarity < 0.999 || hit.TokensSaved != 99 || string(hit.Output) != `{"risk_score": 0.72}` {
		t.Fatalf("unexpected entry: %+v (output %s)", hit, hit.Output)
	}

	near, _ := mock.Embed(ctx, base+" please")
	if hit, err := cache.Lookup(ctx, near); err != nil || hit == nil {
		t.Fatalf("near match should hit: hit=%v err=%v", hit, err)
	}

	far, _ := mock.Embed(ctx, "weather forecast for tomorrow in singapore")
	if hit, err := cache.Lookup(ctx, far); err != nil || hit != nil {
		t.Fatalf("unrelated embedding must be below threshold: hit=%+v err=%v", hit, err)
	}
}
