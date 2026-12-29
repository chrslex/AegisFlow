package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	ProviderMock   = "mock"
	ProviderGemini = "gemini"
)

type Config struct {
	Port     string
	LogLevel slog.Level

	DatabaseURL string
	DBMaxConns  int
	DBTimeout   time.Duration

	RedisAddr     string
	RedisPassword string
	RedisTimeout  time.Duration

	LLMProvider          string
	GeminiAPIKey         string
	GeminiBaseURL        string
	GeminiModel          string
	GeminiEmbeddingModel string
	MockLatency          time.Duration
	MockFailureRate      float64

	LLMTimeout     time.Duration
	RequestTimeout time.Duration

	CacheSimilarityThreshold float64
	CacheWriteWorkers        int
	CacheWriteQueue          int

	RateLimitRPM           int
	RateLimitTPM           int
	CompletionTokenReserve int

	BreakerFailureThreshold int
	BreakerOpenDuration     time.Duration

	MaxPromptBytes  int
	ShutdownTimeout time.Duration

	KafkaBrokers []string

	OutboxPollInterval   time.Duration
	OutboxBatchSize      int
	OutboxWorkers        int
	OutboxPublishTimeout time.Duration

	AgentResultGroup   string
	AgentResultWorkers int
	AgentResultBatch   int

	IdempotencyTTL           time.Duration
	IdempotencyProcessingTTL time.Duration
	DBWriteTimeout           time.Duration
}

func Load() (Config, error) {
	var errs []string
	str := func(key, def string) string {
		if v := os.Getenv(key); v != "" {
			return v
		}
		return def
	}
	integer := func(key string, def int) int {
		v := os.Getenv(key)
		if v == "" {
			return def
		}
		n, err := strconv.Atoi(v)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", key, err))
			return def
		}
		return n
	}
	float := func(key string, def float64) float64 {
		v := os.Getenv(key)
		if v == "" {
			return def
		}
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", key, err))
			return def
		}
		return f
	}
	duration := func(key string, def time.Duration) time.Duration {
		v := os.Getenv(key)
		if v == "" {
			return def
		}
		d, err := time.ParseDuration(v)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", key, err))
			return def
		}
		return d
	}

	c := Config{
		Port:        str("PORT", "8080"),
		DatabaseURL: str("DATABASE_URL", "postgres://aegis:aegis_secret@localhost:5432/aegisflow?sslmode=disable"),
		DBMaxConns:  integer("DB_MAX_CONNS", 20),
		DBTimeout:   duration("DB_TIMEOUT", 500*time.Millisecond),

		RedisAddr:     str("REDIS_ADDR", "localhost:6379"),
		RedisPassword: os.Getenv("REDIS_PASSWORD"),
		RedisTimeout:  duration("REDIS_TIMEOUT", 200*time.Millisecond),

		LLMProvider:          strings.ToLower(str("LLM_PROVIDER", ProviderMock)),
		GeminiAPIKey:         os.Getenv("GEMINI_API_KEY"),
		GeminiBaseURL:        str("GEMINI_BASE_URL", "https://generativelanguage.googleapis.com/v1beta"),
		GeminiModel:          str("GEMINI_MODEL", "gemini-2.5-flash"),
		GeminiEmbeddingModel: str("GEMINI_EMBEDDING_MODEL", "text-embedding-004"),
		MockLatency:          duration("MOCK_LATENCY", 0),
		MockFailureRate:      float("MOCK_FAILURE_RATE", 0),

		LLMTimeout:     duration("LLM_TIMEOUT", 10*time.Second),
		RequestTimeout: duration("REQUEST_TIMEOUT", 30*time.Second),

		CacheSimilarityThreshold: float("CACHE_SIMILARITY_THRESHOLD", 0.92),
		CacheWriteWorkers:        integer("CACHE_WRITE_WORKERS", 4),
		CacheWriteQueue:          integer("CACHE_WRITE_QUEUE", 1024),

		RateLimitRPM:           integer("RATE_LIMIT_RPM", 60000),
		RateLimitTPM:           integer("RATE_LIMIT_TPM", 60000000),
		CompletionTokenReserve: integer("COMPLETION_TOKEN_RESERVE", 256),

		BreakerFailureThreshold: integer("BREAKER_FAILURE_THRESHOLD", 5),
		BreakerOpenDuration:     duration("BREAKER_OPEN_DURATION", 30*time.Second),

		MaxPromptBytes:  integer("MAX_PROMPT_BYTES", 32*1024),
		ShutdownTimeout: duration("SHUTDOWN_TIMEOUT", 15*time.Second),

		KafkaBrokers: splitCSV(str("KAFKA_BROKERS", "localhost:9092")),

		OutboxPollInterval:   duration("OUTBOX_POLL_INTERVAL", 200*time.Millisecond),
		OutboxBatchSize:      integer("OUTBOX_BATCH_SIZE", 100),
		OutboxWorkers:        integer("OUTBOX_WORKERS", 1),
		OutboxPublishTimeout: duration("OUTBOX_PUBLISH_TIMEOUT", 10*time.Second),

		AgentResultGroup:   str("AGENT_RESULT_GROUP", "gateway-workflow-updater"),
		AgentResultWorkers: integer("AGENT_RESULT_WORKERS", 8),
		AgentResultBatch:   integer("AGENT_RESULT_BATCH", 200),

		IdempotencyTTL:           duration("IDEMPOTENCY_TTL", 24*time.Hour),
		IdempotencyProcessingTTL: duration("IDEMPOTENCY_PROCESSING_TTL", 30*time.Second),
		DBWriteTimeout:           duration("DB_WRITE_TIMEOUT", 5*time.Second),
	}

	if err := c.LogLevel.UnmarshalText([]byte(str("LOG_LEVEL", "info"))); err != nil {
		errs = append(errs, fmt.Sprintf("LOG_LEVEL: %v", err))
	}

	switch c.LLMProvider {
	case ProviderMock:
	case ProviderGemini:
		if c.GeminiAPIKey == "" {
			errs = append(errs, "GEMINI_API_KEY is required when LLM_PROVIDER=gemini")
		}
	default:
		errs = append(errs, fmt.Sprintf("LLM_PROVIDER must be %q or %q, got %q", ProviderMock, ProviderGemini, c.LLMProvider))
	}
	if c.CacheSimilarityThreshold <= 0 || c.CacheSimilarityThreshold > 1 {
		errs = append(errs, "CACHE_SIMILARITY_THRESHOLD must be in (0, 1]")
	}
	if c.MockFailureRate < 0 || c.MockFailureRate > 1 {
		errs = append(errs, "MOCK_FAILURE_RATE must be in [0, 1]")
	}
	if c.RateLimitRPM <= 0 || c.RateLimitTPM <= 0 {
		errs = append(errs, "RATE_LIMIT_RPM and RATE_LIMIT_TPM must be positive")
	}
	if c.BreakerFailureThreshold <= 0 {
		errs = append(errs, "BREAKER_FAILURE_THRESHOLD must be positive")
	}
	if c.CacheWriteWorkers <= 0 || c.CacheWriteQueue <= 0 {
		errs = append(errs, "CACHE_WRITE_WORKERS and CACHE_WRITE_QUEUE must be positive")
	}

	if len(c.KafkaBrokers) == 0 {
		errs = append(errs, "KAFKA_BROKERS must list at least one broker")
	}
	if c.OutboxBatchSize <= 0 || c.OutboxWorkers <= 0 || c.OutboxPollInterval <= 0 {
		errs = append(errs, "OUTBOX_BATCH_SIZE, OUTBOX_WORKERS and OUTBOX_POLL_INTERVAL must be positive")
	}
	if c.AgentResultWorkers <= 0 || c.AgentResultBatch <= 0 {
		errs = append(errs, "AGENT_RESULT_WORKERS and AGENT_RESULT_BATCH must be positive")
	}
	if c.IdempotencyTTL <= 0 || c.IdempotencyProcessingTTL <= 0 {
		errs = append(errs, "IDEMPOTENCY_TTL and IDEMPOTENCY_PROCESSING_TTL must be positive")
	}

	if len(errs) > 0 {
		return Config{}, fmt.Errorf("invalid configuration: %s", strings.Join(errs, "; "))
	}
	return c, nil
}

func splitCSV(v string) []string {
	var out []string
	for _, p := range strings.Split(v, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
