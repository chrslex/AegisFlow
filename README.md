# AegisFlow

**A cloud-native AI infrastructure and agentic compliance engine for cross-border payments.**

AegisFlow pairs a high-concurrency **Go LLM gateway** (semantic caching, token-bucket rate
limiting, circuit breaking) with an autonomous **Python compliance agent** orchestrated over
Kafka, so every cross-border transaction is screened against AML/KYC rules — automatically,
in milliseconds, and with a human-in-the-loop (maker-checker) escalation path for the
middle of the risk distribution.

The entire pipeline runs locally in Docker and can be load-tested offline at thousands of
requests per second using a deterministic `LLM_PROVIDER=mock` mode — no external API keys
required.

```
   status: reference implementation · monorepo · Go 1.26+ · Python 3.12+ · PostgreSQL 16 (pgvector) · Redis 7 · Redpanda
```

---

## Table of contents

1. [Executive summary](#executive-summary)
2. [Architecture](#architecture)
3. [End-to-end data flow](#end-to-end-data-flow)
4. [Design decisions and trade-offs](#design-decisions-and-trade-offs)
5. [Repository layout](#repository-layout)
6. [API reference](#api-reference)
7. [Configuration](#configuration)
8. [Observability](#observability)
9. [Quickstart](#quickstart)
10. [Testing](#testing)
11. [Load testing](#load-testing)
12. [Operational notes and production checklist](#operational-notes-and-production-checklist)

---

## Executive summary

| Business capability | How it is delivered |
|---|---|
| **Reduce LLM cost & latency** | pgvector semantic cache (cosine similarity ≥ 0.92) answers repeated prompts without re-invoking the provider; per-tenant token-bucket rate limiting protects spend. |
| **Automatic risk decisions** | A Kafka-decoupled Python agent runs deterministic tools (velocity, regulatory RAG) and one structured LLM call, then the Go gateway applies score thresholds: `< 0.50 → AUTO_APPROVED`, `0.50–0.85 → REQUIRES_HITL_APPROVAL`, `> 0.85 → AUTO_REJECTED`. |
| **Human-in-the-loop** | Compliance officers approve/reject `REQUIRES_HITL_APPROVAL` workflows via a maker-checker endpoint with optimistic locking and an immutable audit trail. |
| **Zero dual-write inconsistency** | Every database state change and its Kafka event are committed atomically via the Transactional Outbox pattern (`FOR UPDATE SKIP LOCKED`). |
| **Auditable by construction** | Every workflow transition — agent or human — emits an immutable audit event to `audit.immutable.log`. |
| **Offline benchmarkable** | `LLM_PROVIDER=mock` gives deterministic embeddings and risk scores, so k6 can hammer the full pipeline with zero external dependencies. |

---

## Architecture

### System overview

```
                                    ┌──────────────────────────────────────────────────────────────┐
                                    │                       AegisFlow gateway (Go)                │
                                    │                                                              │
  ┌──────────┐   POST /api/v1/      │  ┌────────────┐   ┌──────────────┐   ┌────────────────────┐  │
  │  Client  ├──────────────────────┼─▶│ Idempotency │──▶│ Rate limiter │──▶│ Workflow state     │  │
  └──────────┘  evaluate-transaction │  │ (Redis NX) │   │ (Lua, 2      │   │ machine + outbox    │  │
        │       + X-Idempotency-Key │  └────────────┘   │  buckets)    │   │ (single Postgres tx)│  │
        │                           │                   └──────────────┘   └─────────┬──────────┘  │
        │                           │  ┌────────────────────────────────┐           │             │
        │                           │  │ POST /internal/v1/llm/chat     │           │ commit      │
        │                           │  │  semantic cache (pgvector)     │           ▼             │
        │                           │  │  circuit breaker + providers  │   ┌────────────────────┐  │
        │                           │  │  mock ⇄ gemini                 │   │ outbox_events      │  │
        │                           │  └───────────────┬────────────────┘   └─────────┬──────────┘  │
        │                           └──────────────────┼─────────────────────────────┼──────────────┘
        │                                              │                             │
        │                        agent calls LLM proxy │                             │ FOR UPDATE SKIP LOCKED
        │                                              │                             │ (outbox relay)
        │                                              │                             ▼
        │                                           ┌───┴───┐                ┌──────────────────┐
        │                                           │ Redis │                │     Redpanda      │
        │                                           │  7    │                │ (Kafka API)      │
        │                                           └───┬───┘                └───┬──────────┬───┘
        │                              velocity ZSET│      │cache+ratelimit       │          │
        │                                           │      └──────────┬───────────┘          │
        │                                           │                 │                      │
        │                            ┌──────────────┴─────────┐       │ tx.evaluation.requested
        │                            │  agent-py (Python 3.12)│◀──────┘
        │                            │                        │
        │                            │  1. velocity check ────┼──▶ Redis (24h rolling window)
        │                            │  2. regulatory RAG ────┼──▶ Postgres (pgvector rules)
        │                            │  3. structured LLM ────┼──▶ gateway /internal/v1/llm/chat
        │                            │  4. verdict ───────────┼──▶ tx.agent.completed  ──────▶ gateway
        │                            └────────────────────────┘          consumer applies thresholds,
        │                                                                   writes audit event via outbox
        │
        │   POST /api/v1/workflows/{id}/decide   (maker-checker, humans only)
        └──────────────────────────────────────────────────────────────▶ gateway → optimistic-locked
                                                    transition + audit event
```

### Component graph

```mermaid
flowchart LR
    subgraph Gateway["gateway-go (Go)"]
        API[HTTP API + LLM proxy]
        OUTBOX[Outbox relay<br/>FOR UPDATE SKIP LOCKED]
        UPDATER[tx.agent.completed consumer]
    end

    subgraph Data["Data plane"]
        PG[(PostgreSQL 16<br/>pgvector)]
        REDIS[(Redis 7)]
        RP[[Redpanda]]
    end

    AGENT["agent-py (Python)<br/>velocity + RAG + LLM"]
    CLIENT([Client])
    OFFICER([Compliance officer])
    PROM[Prometheus]

    CLIENT -->|evaluate-transaction| API
    OFFICER -->|decide APPROVE/REJECT| API
    API --> PG
    API --> REDIS
    API <-->|structured LLM call| AGENT
    OUTBOX -->|tx.evaluation.requested| RP
    RP -->|tx.evaluation.requested| AGENT
    AGENT -->|tx.agent.completed| RP
    RP -->|tx.agent.completed| UPDATER
    UPDATER --> PG
    AGENT --> PG
    AGENT --> REDIS
    OUTBOX -->|audit.immutable.log| RP
    PROM --> Gateway
    PROM --> AGENT
```

### One transaction, end to end

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as gateway-go
    participant PG as PostgreSQL
    participant K as Redpanda
    participant R as Redis
    participant A as agent-py
    participant CO as Reviewer

    C->>G: POST /evaluate-transaction (X-Idempotency-Key)
    G->>R: SET NX idempotency lock + token bucket
    G->>PG: INSERT workflow (PENDING_AGENT_REVIEW)<br/>+ INSERT outbox_event — one transaction
    G-->>C: 202 Accepted {workflow_id}

    loop until PUBLISHED (200ms poll)
        G->>PG: SELECT ... FOR UPDATE SKIP LOCKED
        G->>K: publish tx.evaluation.requested
        G->>PG: UPDATE status = PUBLISHED
    end

    K->>A: consume tx.evaluation.requested
    A->>R: velocity update/check (24h window, ZADD NX)
    A->>PG: regulatory_rules RAG lookup (pgvector)
    A->>G: POST /internal/v1/llm/chat (structured JSON)
    G-->>A: {risk_score, flags, reasoning, ...}
    A->>K: publish tx.agent.completed

    K->>G: consume tx.agent.completed
    G->>PG: optimistic-locked transition by thresholds<br/>+ audit event via outbox
    G->>K: audit.immutable.log (AGENT_EVALUATION)

    alt risk 0.50–0.85
        C->>G: GET /workflows/{id} → REQUIRES_HITL_APPROVAL
        CO->>G: POST /decide (APPROVE, expected_version)
        G->>PG: transition → HITL_APPROVED + audit event
    end
```

---

## End-to-end data flow

1. **Ingestion** — `POST /api/v1/evaluate-transaction` with a required `X-Idempotency-Key`.
   Redis provides the fast path (`SET NX EX`) and an in-flight guard (409 for concurrent
   duplicates); the Postgres `UNIQUE(idempotency_key)` constraint is the authoritative
   guarantee, so correctness survives a Redis outage.
2. **Atomic write** — the workflow row (`PENDING_AGENT_REVIEW`) and its
   `tx.evaluation.requested` outbox event are inserted in **one transaction**.
3. **Outbox relay** — a background worker claims up to 100 pending events with
   `FOR UPDATE SKIP LOCKED`, publishes to Redpanda (acks=all, idempotent producer,
   `outbox-id` header), and marks them `PUBLISHED`.
4. **Agent evaluation** — `agent-py` consumes the event and runs three tools:
   a **velocity check** (Redis Lua, 24h rolling window per sender, idempotent under
   redelivery), a **regulatory RAG lookup** (corridor-scoped pgvector similarity), and one
   **structured LLM call** through the gateway's `/internal/v1/llm/chat`.
5. **Verdict** — the agent emits `tx.agent.completed`; the gateway validates the payload,
   applies the thresholds with optimistic locking (version bump), and writes an
   `AGENT_EVALUATION` audit event through the outbox.
6. **Maker-checker** — officers decide `REQUIRES_HITL_APPROVAL` workflows via
   `POST /api/v1/workflows/{id}/decide` (optional `expected_version` guards stale views);
   every decision is audited (`HITL_DECISION` trigger).

---

## Design decisions and trade-offs

| # | Decision | Alternatives | Rationale / accepted cost |
|---|---|---|---|
| 1 | **Transactional outbox** for every Kafka emission | Dual writes (DB + Kafka); Kafka transactions; CDC/Debezium | Dual writes can lose or orphan events on any crash between the two systems. Debezium is the gold standard but adds an entire container and operational surface; a polling relay with `FOR UPDATE SKIP LOCKED` is ~150 lines, has no extra moving parts, and scales horizontally. **Accepted cost:** delivery is *at-least-once* — consumers de-duplicate on `event_id`/`outbox-id`. |
| 2 | **Two-layer idempotency**: Redis `SET NX EX` in front of a Postgres unique constraint | Redis only; Postgres only | Redis-only loses correctness if Redis is flushed or lags; Postgres-only makes every duplicate a full write-path round trip. The hybrid gives a sub-millisecond replay path *and* a correctness floor. **Accepted cost:** a Redis-less request pays one extra SELECT. |
| 3 | **Agent verdicts bypass the semantic cache** (`AGENT_BYPASS_CACHE=true`) | Cache verdicts like any other prompt | Measured with the mock embedder: a clean 150 SGD prompt scored **0.998** cosine similarity to a 450,000 SGD prompt and 0.995 to a structuring-pattern prompt — everything would hit a stale verdict. Risk prompts share most of their text (instructions + corridor rules), so similarity ≠ same risk. The cache stays valuable for generic prompts; verdicts pay the full LLM cost. **Accepted cost:** one provider call per verdict. |
| 4 | **Optimistic locking** (`version = version + 1`) for all transitions | Pessimistic row locks; serializable isolation | Compliance workflows are read-heavy and contention is rare, but redelivery and concurrent deciders must never double-apply. Optimistic locking is cheap, detects races without lock waits, and matches the SPEC. **Accepted cost:** rare retries on conflict. |
| 5 | **Mock provider as a first-class citizen** (`LLM_PROVIDER=mock\|gemini`) | Test doubles in CI only | A deterministic, local, sub-millisecond provider (hashing-trick embeddings + keyword scoring) makes the whole pipeline reproducible offline, per AGENTS.md. **Accepted cost:** mock scores are illustrative, not real risk assessments. |
| 6 | **Circuit breaker with fallback**, fallback results never cached | Retry storms; cache-everything | After 5 consecutive failures the provider is benched for 30s and a fallback answers; the breaker state is exported as a gauge. **Accepted cost:** fallback answers may be lower quality — hence never cached and always labeled (`model_used`). |
| 7 | **Money as exact decimals end-to-end** (Go `json.Number` → string; Python `Decimal`) | float64 everywhere | Floats silently corrupt amounts (`0.1 + 0.2`), which is unacceptable in compliance. Kafka payloads carry amounts as decimal strings. **Accepted cost:** every layer must re-parse. |
| 8 | **Strict Pydantic v2 at every boundary**; inbound events tolerate unknown fields | Ad-hoc JSON | Malformed payloads are dropped into the DLQ with a structured reason instead of crashing the worker; unknown future fields don't break old consumers. |
| 9 | **Redpanda** as the broker | Apache Kafka + ZooKeeper/KRaft | Kafka-API compatible, single container, ~512 MB in dev mode, faster cold start — ideal for a laptop-grade stack. Swap the image for a real Kafka in production with no code change. |
| 10 | **Velocity via `ZADD NX` scored by server time** | `INCR` counters | Counters double-count on redelivery; the ZSET member is the workflow id, so a replayed Kafka message cannot inflate a customer's velocity. **Accepted cost:** the ZSET grows within the window (TTL-bounded). |
| 11 | **Prompt-injection hardening**: remittance notes are angle-bracket-stripped inside a marked `<transaction>` block; the mock scorer only reads that block | Trust the LLM to ignore instructions | Customer text cannot forge prompt sections (e.g. fake `regulatory_rules`), and rule text mentioning "structuring" cannot flag an unrelated transaction. |
| 12 | **DLQ = terminal disposition** | Automatic re-drive; sweeper | A payload that fails 3 attempts or is unparseable cannot succeed by retrying; it lands on `tx.evaluation.dlq` with full forensic context. **Known gap:** the workflow stays `PENDING_AGENT_REVIEW` — see the ops checklist. |
| 13 | **Static FX table** for USD conversion | Live rates feed | Deterministic, zero-dependency velocity metrics for the demo. Swap in a feed before production use. |

---

## Repository layout

```
aegisflow/
├── SPEC.md                        # the product/engineering source of truth
├── AGENTS.md                      # coding standards (Go / Python / testing)
├── README.md
├── Makefile                       # up / down / migrate / topics / seed / test / loadtest
├── docker-compose.yml             # postgres+pgvector, redis, redpanda, prometheus, both services
├── .env.example                   # every tunable, with defaults
├── migrations/
│   └── 001_init_schema.sql        # workflows, outbox, semantic cache, regulatory rules
├── deploy/
│   └── prometheus.yml             # scrape configs for all services
├── benchmarks/
│   └── loadtest.k6.js             # idempotency / cache / e2e scenarios
└── services/
    ├── gateway-go/                # Go 1.26+, pgx/v5, go-redis, franz-go
    │   ├── cmd/server/            # wiring, graceful shutdown
    │   └── internal/
    │       ├── api/               # HTTP handlers (ingest, decide, LLM chat, ops)
    │       ├── config/            # env parsing with validation
    │       ├── db/                # pgx pool
    │       ├── idempotency/       # Redis SET NX EX + safe release
    │       ├── ratelimit/         # Lua dual token bucket
    │       ├── llmproxy/          # breaker, providers, pgvector cache, service
    │       ├── outbox/            # SKIP LOCKED relay + Kafka publisher
    │       ├── agentresults/      # tx.agent.completed consumer
    │       ├── workflow/          # store (transitions, optimistic locks), events
    │       ├── metrics/           # Prometheus registry
    │       └── testutil/           # throwaway-database helper for tests
    └── agent-py/                  # Python 3.12, aiokafka, asyncpg, aiohttp, structlog
        ├── app/
        │   ├── main.py            # wiring, health/metrics server, signals
        │   ├── config.py          # pydantic-settings
        │   ├── schemas.py         # strict models for every payload
        │   ├── consumer.py        # Kafka plumbing, retries, DLQ
        │   ├── agent.py           # tool orchestration + prompt building
        │   ├── tools.py           # velocity (Redis Lua), regulatory RAG (pgvector)
        │   ├── llm_client.py      # gateway client with retry classification
        │   ├── embedder_factory.py # mock vs Gemini embedder selection
        │   ├── embeddings.py      # mock (hashing trick) + Gemini embedders
        │   ├── errors.py          # retryable/non-retryable error types
        │   ├── logging_setup.py   # structlog configuration
        │   ├── metrics.py         # Prometheus metrics
        │   └── seed.py            # sample MAS/BNM/HKMA rules
        └── tests/                 # pytest (unit + integration against Postgres/Redis)
```

---

## API reference

| Endpoint | Method | Purpose | Key contract |
|---|---|---|---|
| `/api/v1/evaluate-transaction` | POST | Ingest a cross-border payment | Requires `X-Idempotency-Key` (1–128 visible ASCII). Optional `X-Tenant-ID` (default `default-tenant`) drives rate limiting. Returns `202` `{workflow_id, status, idempotent_replay, created_at}`. |
| `/api/v1/workflows/{id}` | GET | Inspect a workflow | Full record incl. `status`, `risk_score`, `agent_reasoning`, `version`. |
| `/api/v1/workflows/{id}/decide` | POST | Maker-checker decision | Only from `REQUIRES_HITL_APPROVAL`. Body `{reviewer_id, decision: APPROVE\|REJECT, review_notes?, expected_version?}`. `409` with `current_status` on wrong state. |
| `/internal/v1/llm/chat` | POST | Structured risk assessment (agent only) | Body `{tenant_id, prompt, bypass_cache}`. Rate-limited per tenant; returns `{cache_hit, model_used, latency_ms, output{risk_score, flags, reasoning, recommended_action}}`. |
| `/healthz`, `/readyz`, `/metrics` | GET | Ops | Both services. Readiness pings Postgres/Redis; the agent also reports its Kafka consumer readiness. |

---

## Configuration

All defaults are production-sane but sized for a laptop. The common tunables live in
`.env.example` (copy to `.env` and edit); additional defaults are documented in the
service configs.

### gateway-go (selection)

| Variable | Default | Meaning |
|---|---|---|
| `LLM_PROVIDER` | `mock` | `mock` (offline, deterministic) or `gemini` |
| `RATE_LIMIT_RPM` / `RATE_LIMIT_TPM` | 60000 / 60,000,000 | Per-tenant requests/min and estimated LLM tokens/min |
| `CACHE_SIMILARITY_THRESHOLD` | `0.92` | pgvector cosine similarity for semantic-cache hits |
| `BREAKER_FAILURE_THRESHOLD` / `BREAKER_OPEN_DURATION` | 5 / 30s | Provider circuit breaker |
| `OUTBOX_BATCH_SIZE` / `OUTBOX_WORKERS` / `OUTBOX_POLL_INTERVAL` | 100 / 1 / 200ms | Outbox relay throughput |
| `IDEMPOTENCY_TTL` / `IDEMPOTENCY_PROCESSING_TTL` | 24h / 30s | Redis idempotency retention and in-flight guard |
| `MOCK_FAILURE_RATE` / `MOCK_LATENCY` | 0 / 0s | Failure-injection drills |

### agent-py (selection)

| Variable | Default | Meaning |
|---|---|---|
| `AGENT_CONCURRENCY` | 32 | Evaluations in flight per instance |
| `AGENT_BYPASS_CACHE` | `true` | Verdicts skip the semantic cache (see trade-off #3) |
| `MAX_ATTEMPTS` | 3 | Retries before the DLQ |
| `FX_RATES_JSON` | static table | USD conversion for velocity |
| `REGULATORY_TOP_K` | 3 | Rules retrieved per evaluation |

---

## Observability

Prometheus scrapes everything (`deploy/prometheus.yml`, UI at `http://localhost:9090`).

**gateway-go** (`/metrics`): request count/latency histograms, semantic cache hits/misses,
rate-limit rejections (by tenant+reason), circuit breaker state gauge (0 closed / 1 half-open /
2 open), outbox events published by topic, workflow transitions by from→to.

**agent-py** (`:8000/metrics`): consumed/evaluated counters, evaluation duration histogram,
per-tool latency (velocity / regulatory / LLM), retries, DLQ by error type, in-flight gauge.

Useful ad-hoc queries:

```sql
-- outbox backlog and failures
SELECT status, count(*), max(retry_count) FROM outbox_events GROUP BY status;
-- workflows stuck pending (DLQ'd or starved)
SELECT id, created_at FROM compliance_workflows WHERE status = 'PENDING_AGENT_REVIEW' AND created_at < now() - interval '10 minutes';
```

```bash
docker exec aegisflow-redpanda rpk topic consume tx.evaluation.dlq -o end -f '%v\n'
```

---

## Quickstart

```bash
make agent-setup        # one-time: Python venv for agent-py (Python 3.12)
make up                 # postgres, redis, redpanda, prometheus
make migrate            # apply migrations/001_init_schema.sql
make topics             # create the four Kafka topics
make seed              # sample MAS/BNM/HKMA rules (LLM_PROVIDER=mock embeddings)

# either run everything in Docker (builds both services) ...
make up-all

# ... or run both services from source (use two terminals)
cd services/gateway-go && go run ./cmd/server
cd services/agent-py && .venv/bin/python -m app.main
```

Smoke test the loop (needs both services):

```bash
KEY="demo-$(date +%s)"
curl -s -X POST localhost:8080/api/v1/evaluate-transaction \
  -H "X-Idempotency-Key: $KEY" -H 'Content-Type: application/json' \
  -d '{"sender_id":"USR-99281","receiver_id":"MERCH-8812","corridor":"SG_ID","amount":45000.00,
       "currency":"SGD","remittance_notes":"Urgent invoice settlement for offshore consulting services split into partial payment"}'
# → {"workflow_id":"...","status":"PENDING_AGENT_REVIEW","idempotent_replay":false,...}

sleep 3 && curl -s localhost:8080/api/v1/workflows/<workflow_id>
# → status REQUIRES_HITL_APPROVAL, risk_score 0.793, full agent_reasoning

curl -s -X POST localhost:8080/api/v1/workflows/<workflow_id>/decide \
  -H 'Content-Type: application/json' \
  -d '{"reviewer_id":"COMPLIANCE-OFFICER-01","decision":"APPROVE","review_notes":"Invoice verified."}'
```

Tear down with `make down` (removes volumes) or `make stop`.

---

## Testing

```bash
make test              # Go unit tests + agent-py unit tests (no infra needed)
make test-integration   # everything above + tests that use running Postgres/Redis.
                       # Isolated: Go tests create throwaway databases,
                       # Python tests use throwaway schemas.
```

The Go suite covers the token-bucket limiter (atomicity, refill, tenant isolation),
idempotency lifecycle, breaker state machine, semantic cache thresholds against real
pgvector, outbox claiming under four concurrent relays (no double-publish), and
transition/decision races (exactly one winner). The Python suite covers schema
strictness, prompt injection neutralisation, retry/DLQ policy, velocity idempotency
under 50-way concurrency, and the regulatory lookup ranking.

---

## Load testing

The pipeline is designed to be benchmarked **offline**: with `LLM_PROVIDER=mock` no
external API is ever hit, per AGENTS.md.

### Prerequisites

```bash
brew install k6          # or https://grafana.com/docs/k6/latest/set-up/
make up && make migrate && make topics && make seed
make up-all              # or run the gateway and agent from source
curl -s localhost:8080/readyz   # must return {"status":"ready"}
```

### Scenarios

`benchmarks/loadtest.k6.js` runs three scenarios concurrently:

| Scenario | What it hammers | What "pass" means |
|---|---|---|
| **idempotency** | 6 concurrent duplicates of one fresh `X-Idempotency-Key`, then a follow-up replay | Exactly **one** `idempotent_replay:false` per key; siblings see a replay or an in-flight 409; every key eventually replays `true`. Metric: `aegis_idempotency_keys_ok` ≥ 0.99. |
| **llm_cache** | `/internal/v1/llm/chat` with a pool of near-duplicate prompts + a share of unique prompts | Pool prompts hit the pgvector cache (cheap, `cache_hit:true`), unique prompts miss (no stale verdicts). Metrics: `aegis_cache_hit_ratio`, hits/misses counters. |
| **e2e** | `evaluate-transaction` → poll until a terminal status | Measures **time-to-verdict** through outbox → Kafka → agent → gateway consumer → Postgres. Metrics: `aegis_e2e_success` ≥ 0.95, `aegis_e2e_time_to_verdict` (p95), verdict mix. |

### Running

```bash
make loadtest        # smoke profile (~1 min, modest load — CI-style verification)
make loadtest-full   # sustained load (~3 min, e2e ramps to 200 VUs)
make loadtest-cold   # smoke with an emptied semantic cache (cold-start measurement)

# or directly, against a non-default gateway
BASE_URL=http://gateway.internal:8080 PROFILE=full k6 run benchmarks/loadtest.k6.js
```

Profile shape: **smoke** = idempotency 2 VUs / cache 5 VUs / e2e 5 VUs for 30–45s.
**full** = idempotency 10 VUs 2m, cache 50 VUs 2m, e2e ramping 50→100→200 VUs 2.5m.

Each scenario uses one **tenant per VU** (`X-Tenant-ID`/`tenant_id`), because every
tenant is individually capped at `RATE_LIMIT_RPM` (default 60k/min = 1000 rps) — with
a shared tenant the cache scenario would measure the rate limiter, not the cache.

### Knobs (all `k6 run -e`)

| Env | Default | Effect |
|---|---|---|
| `PROFILE` | `smoke` | `smoke` or `full` |
| `BASE_URL` | `http://localhost:8080` | Gateway base URL |
| `CACHE_BYPASS` | `false` | Send `bypass_cache:true` to the LLM endpoint (kills the hit ratio — used to measure raw provider throughput) |
| `PROMPT_POOL` | `50` | Size of the near-duplicate prompt pool |
| `UNIQUE_PROMPT_RATIO` | `0.1` | Share of prompts expected to miss the cache |
| `BURST` | `6` | Concurrent duplicates per idempotency key |
| `E2E_TIMEOUT` / `POLL` | `30` / `0.1` | Seconds to await a verdict / poll interval |

### Cold vs warm cache

The semantic cache persists between runs (`make loadtest-cold` resets it). Warm
runs should show `aegis_cache_hit_ratio` converging on `1 − UNIQUE_PROMPT_RATIO`
(≈ 0.9 with defaults): pool prompts are near-duplicates that hit, unique prompts
are built to miss. `aegis_cache_stale_hit_ratio` (unique prompts served from the
cache anyway) must stay ~0 — approximate similarity always allows rare one-off
collisions, so the threshold is `<2%`, which catches systemic pollution (a bad
prompt design produced ~100% stale hits during development and failed exactly this
check).

### Headroom for 5,000+ RPS

The compose defaults (`RATE_LIMIT_RPM=60000`, `RATE_LIMIT_TPM=60,000,000`, mock provider)
keep rate limiting out of the way for the smoke profile, but at full-profile rates the
*e2e* path funnels through the agent's single `internal-agent` LLM tenant (1000 rps).
The k6 script gives every VU its own `X-Tenant-ID` for ingestion, but clients that omit
`X-Tenant-ID` share the `default-tenant` ingestion bucket (also 1000 rps). For sustained
high load:

```bash
RATE_LIMIT_RPM=300000 RATE_LIMIT_TPM=300000000 AGENT_CONCURRENCY=64 \
  docker compose --profile apps up -d
```

While a full-profile run executes, watch:
- gateway: `aegis_outbox_events_published_total` rate vs. ingestion rate (relay keep-up),
  `aegis_semantic_cache_misses_total` (provider load),
- agent: `agent_evaluations_in_flight` (saturation), per-tool latencies,
- Postgres: connections (raise `DB_MAX_CONNS`), outbox backlog query above.

On this stack (Apple Silicon laptop, Docker Desktop) the full profile reached
~1,870 req/s aggregate and ~250 complete evaluate→verdict transactions/s; the
binding constraint was agent evaluation throughput (`AGENT_CONCURRENCY=64`), not
the gateway. Raise `AGENT_CONCURRENCY`, `OUTBOX_WORKERS` and `DB_MAX_CONNS`
together to scale further.

### Reading the results

Actual `make loadtest-full` output on the reference laptop (all thresholds green):

```
aegis_cache_hit_ratio...............: 89.99%  124594 out of 138440   ← near the 0.9 design ceiling
aegis_cache_stale_hit_ratio.........: 0.00%   0 out of 13846        ← no unique prompt served stale
aegis_cache_responses_valid.........: 100.00% 138440 out of 138440
aegis_e2e_success...................: 100.00% 42325 out of 42325    ← 42k transactions, zero lost
aegis_e2e_time_to_verdict...........: avg=320ms  med=234ms  p(95)=477ms  max=3.83s
aegis_e2e_verdicts_total............: 42325   248.6/s               ← end-to-end throughput
aegis_idempotency_creations_total..: 3554    (one per key)
aegis_idempotency_conflicts_total..: 17673                          ← in-flight 409s, guard working
aegis_idempotency_keys_ok...........: 100.00% 3554 out of 3554     ← never two workflows per key
http_req_failed.....................: 0.00%   0 out of 318657
checks_succeeded....................: 100.00% 556512 out of 556512
http_reqs...........................: 318657  1871.8/s
```

- `time_to_verdict` is dominated by the outbox poll interval (200ms default) plus the
  Kafka round-trips; lower `OUTBOX_POLL_INTERVAL` if you need tighter verdict SLAs.
- A high `aegis_idempotency_conflicts_total` is healthy — it is the in-flight guard
  answering concurrent duplicates with 409 while exactly one creation proceeds.
- `http_req_failed` only counts transport/5xx; legitimate 4xx dispositions
  (409/422/429) are classified by the scenario checks instead.

---

## Operational notes and production checklist

**Known gaps in this reference implementation**

- **DLQ'd workflows stay `PENDING_AGENT_REVIEW`.** Nothing re-drives `tx.evaluation.dlq`.
  Production needs either a sweeper that re-queues after fixing the root cause, or an
  explicit ops runbook + alert on DLQ messages (`agent_dlq_published_total`).
- **`reviewer_id` is unauthenticated.** In production it must come from an authn/authz
  layer (mTLS/OIDC), never the request body; decisions should be signed.
- **Static FX table.** Replace with a rates feed; unknown currencies currently DLQ.
- **Outbox retention.** `PUBLISHED` rows are never pruned — add a retention job
  (e.g. `DELETE WHERE status='PUBLISHED' AND published_at < now()-interval '30 days'`).
- **Seed rules are illustrative paraphrases**, not legal text. Do not use for actual
  compliance decisions without licensed regulatory content.
- **At-least-once delivery** everywhere — every consumer is idempotent (workflow status
  guards, `ZADD NX` velocity), but new consumers must be designed that way.

**Production hardening checklist**

- TLS on every hop (gateway↔clients, gateway↔Kafka, agent↔everything).
- Secrets manager instead of env-var API keys; `GEMINI_API_KEY` never in compose.
- Horizontal scale: gateway is stateless (raise `OUTBOX_WORKERS` per instance safely —
  `SKIP LOCKED` fans out); agent scales per consumer group; Redis must be clustered for
  the hash-tagged keys to stay atomic.
- Postgres HA, and consider moving from polling relay to Debezium CDC at high write volume.
- Alerting rules on: breaker open (`aegis_circuit_breaker_state == 2`), outbox backlog
  (`SELECT count(*) WHERE status='PENDING'`), DLQ rate, verdict latency p95, workflows
  pending > N minutes.
- Load-test `PROFILE=full` in a staging environment that mirrors production sizing;
  the mock provider removes LLM latency, so add `MOCK_LATENCY=800ms` to approximate a
  real provider when tuning timeouts.

---

*Compliance disclaimer: AegisFlow is a technical reference implementation. The seeded
regulatory rules, mock risk scores and FX rates are illustrative demo data, not legal or
compliance advice.*
