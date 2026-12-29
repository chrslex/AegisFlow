# AGENTS.md — Coding Standards for OpenCode
- Follow `SPEC.md` strictly as the single source of truth.
- **Golang (`services/gateway-go`):** Use Go 1.23+, `pgx/v5` (no heavy ORMs like GORM, write clean raw SQL for performance), `redis/go-redis/v9`, and `twmb/franz-go` or `segmentio/kafka-go`. Enforce context timeouts, structured logging (`log/slog`), and graceful shutdown on `SIGINT`/`SIGTERM`.
- **Python (`services/agent-py`):** Use Python 3.12+, strict `Pydantic v2` models for all Kafka payloads and LLM outputs, `async/await` everywhere, and `structlog`.
- **Testing & Reproducibility:** Always provide a toggleable `LLM_PROVIDER=mock|gemini` environment variable so the entire system can be load-tested offline at 5,000+ RPS without hitting external API rate limits.