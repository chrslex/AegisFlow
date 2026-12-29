package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/aegisflow/gateway-go/internal/agentresults"
	"github.com/aegisflow/gateway-go/internal/api"
	"github.com/aegisflow/gateway-go/internal/config"
	"github.com/aegisflow/gateway-go/internal/db"
	"github.com/aegisflow/gateway-go/internal/idempotency"
	"github.com/aegisflow/gateway-go/internal/llmproxy"
	"github.com/aegisflow/gateway-go/internal/metrics"
	"github.com/aegisflow/gateway-go/internal/outbox"
	"github.com/aegisflow/gateway-go/internal/ratelimit"
	"github.com/aegisflow/gateway-go/internal/workflow"
)

func main() {
	if err := run(); err != nil {
		slog.Error("gateway terminated", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := db.NewPool(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		return err
	}
	defer pool.Close()

	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.RedisAddr,
		Password:     cfg.RedisPassword,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  cfg.RedisTimeout,
		WriteTimeout: cfg.RedisTimeout,
	})
	defer rdb.Close()
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = rdb.Ping(pingCtx).Err()
	cancel()
	if err != nil {
		return err
	}

	m := metrics.New()

	var primary llmproxy.Provider
	switch cfg.LLMProvider {
	case config.ProviderGemini:
		primary = llmproxy.NewGemini(llmproxy.GeminiConfig{
			APIKey:         cfg.GeminiAPIKey,
			BaseURL:        cfg.GeminiBaseURL,
			Model:          cfg.GeminiModel,
			EmbeddingModel: cfg.GeminiEmbeddingModel,
		})
	default:
		primary = llmproxy.NewMock(cfg.MockLatency, cfg.MockFailureRate)
	}
	// The fallback never injects failures so it always remains a safe last resort.
	fallback := llmproxy.NewMock(0, 0)

	cache := llmproxy.NewPGCache(pool, cfg.CacheSimilarityThreshold, cfg.DBTimeout, cfg.CacheWriteWorkers, cfg.CacheWriteQueue, log)

	svc := llmproxy.NewService(llmproxy.Options{
		Primary:          primary,
		Fallback:         fallback,
		Cache:            cache,
		Metrics:          m,
		Logger:           log,
		Timeout:          cfg.LLMTimeout,
		BreakerThreshold: cfg.BreakerFailureThreshold,
		BreakerOpenFor:   cfg.BreakerOpenDuration,
	})

	limiter := ratelimit.New(rdb, ratelimit.Config{RPM: cfg.RateLimitRPM, TPM: cfg.RateLimitTPM})

	workflows := workflow.NewStore(pool)
	idem := idempotency.New(rdb, cfg.IdempotencyTTL, cfg.IdempotencyProcessingTTL)

	publisher, err := outbox.NewKafkaPublisher(cfg.KafkaBrokers, cfg.OutboxPublishTimeout)
	if err != nil {
		return err
	}
	defer publisher.Close()

	// Background workers (outbox relays, agent-result consumer) outlive the
	// HTTP server so work accepted by in-flight requests is still processed
	// during shutdown.
	bgCtx, stopBackground := context.WithCancel(context.Background())
	defer stopBackground()
	var bgWorkers sync.WaitGroup
	for i := 0; i < cfg.OutboxWorkers; i++ {
		relay := outbox.NewRelay(pool, publisher, m, log.With("component", "outbox-relay", "worker", i), outbox.Config{
			BatchSize:      cfg.OutboxBatchSize,
			PollInterval:   cfg.OutboxPollInterval,
			PublishTimeout: cfg.OutboxPublishTimeout,
		})
		bgWorkers.Add(1)
		go func() {
			defer bgWorkers.Done()
			relay.Run(bgCtx)
		}()
	}

	resultsConsumer, err := agentresults.NewConsumer(
		agentresults.NewHandler(workflows, m, log.With("component", "agent-results"), cfg.DBWriteTimeout),
		log.With("component", "agent-results"),
		agentresults.Config{
			Brokers:  cfg.KafkaBrokers,
			Group:    cfg.AgentResultGroup,
			Topic:    workflow.TopicAgentCompleted,
			Workers:  cfg.AgentResultWorkers,
			MaxBatch: cfg.AgentResultBatch,
		})
	if err != nil {
		return err
	}
	defer resultsConsumer.Close()
	bgWorkers.Add(1)
	go func() {
		defer bgWorkers.Done()
		resultsConsumer.Run(bgCtx)
	}()

	handler := api.NewHandler(api.Deps{
		Chat:        svc,
		Limiter:     limiter,
		Metrics:     m,
		Logger:      log,
		Workflows:   workflows,
		Idempotency: idem,
		Ready: []api.Pinger{
			pool.Ping,
			func(ctx context.Context) error { return rdb.Ping(ctx).Err() },
		},
		RequestTimeout:         cfg.RequestTimeout,
		DBWriteTimeout:         cfg.DBWriteTimeout,
		RedisTimeout:           cfg.RedisTimeout,
		MaxPromptBytes:         cfg.MaxPromptBytes,
		CompletionTokenReserve: cfg.CompletionTokenReserve,
	})

	srv := &http.Server{
		Addr:              net.JoinHostPort("", cfg.Port),
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      cfg.RequestTimeout + 5*time.Second,
		IdleTimeout:       90 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Info("gateway listening", "addr", srv.Addr, "llm_provider", cfg.LLMProvider,
			"cache_threshold", cfg.CacheSimilarityThreshold, "rpm", cfg.RateLimitRPM, "tpm", cfg.RateLimitTPM)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		log.Info("shutdown signal received")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("http shutdown", "error", err)
	}
	stopBackground()
	bgWorkers.Wait()
	cache.Close()
	log.Info("shutdown complete")
	return nil
}
