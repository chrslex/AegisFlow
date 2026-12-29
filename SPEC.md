# SPEC.md — Technical Specification & PRD: AegisFlow

## 1. Project Overview & Business Case
- **Project Name:** AegisFlow
- **Summary:** A cloud-native, high-concurrency AI Infrastructure & Agentic Compliance Engine combining a Golang LLM Gateway (semantic caching, token rate-limiting, circuit breaking) with a Python Autonomous Agent Worker orchestrated via Apache Kafka (Redpanda) for real-time cross-border financial AML/KYC risk evaluation and human-in-the-loop (HITL) maker-checker workflows.

### Core Engineering Goals
1. **Production AI Cost & Latency Optimization:** Reduce LLM inference costs and latency using PostgreSQL `pgvector` semantic caching (cosine similarity >= 0.92) and multi-provider circuit breaking.
2. **High-Throughput Polyglot Architecture:** Use Go (Golang 1.23+) for the I/O-bound, low-latency gateway and transactional state machine, decoupled from Python 3.12+ AI reasoning workers via Kafka.
3. **Zero Dual-Write Inconsistency:** Implement the Transactional Outbox Pattern (`FOR UPDATE SKIP LOCKED`) in PostgreSQL so database state changes and Kafka event emissions are strictly atomic.
4. **Offline Benchmarkability:** Support a toggleable `LLM_PROVIDER=mock|gemini` mode so the entire pipeline can be load-tested via `k6` at thousands of RPS locally without hitting external API rate limits.

---

## 2. System Architecture & Data Flow

1. **Ingestion (`POST /api/v1/evaluate-transaction`):**
   - Client sends a cross-border payment payload with an `X-Idempotency-Key` header to `gateway-go`.
   - `gateway-go` checks Redis Lua Token Bucket rate limiter and Redis idempotency lock (`SET NX EX`).
   - `gateway-go` inserts the transaction with status `PENDING_AGENT_REVIEW` into `compliance_workflows` AND inserts an event into `outbox_events` inside a single PostgreSQL transaction.
2. **Outbox Relay (`gateway-go` background worker):**
   - Polls `outbox_events` (`WHERE status = 'PENDING' FOR UPDATE SKIP LOCKED LIMIT 100`), publishes messages to Kafka topic `tx.evaluation.requested`, and marks rows `PUBLISHED`.
3. **Autonomous Agent Evaluation (`agent-py` worker):**
   - Consumes `tx.evaluation.requested` from Kafka.
   - Executes deterministic tools:
     a. **Velocity Check:** Updates and queries Redis for sender's 24h rolling transaction count and total USD volume.
     b. **Regulatory RAG Lookup:** Queries `regulatory_rules` table in PostgreSQL (`pgvector`) for corridor-specific AML/KYC rules (e.g., `SG_ID`, `MY_SG`, `HK_SG`).
   - Calls `gateway-go` internal LLM proxy (`POST /internal/v1/llm/chat`) to synthesize rules, velocity metrics, and remittance notes into a structured JSON risk assessment.
   - Emits final assessment to Kafka topic `tx.agent.completed` (or routes to `tx.evaluation.dlq` after 3 failed retries).
4. **Workflow State Transition (`gateway-go` consumer):**
   - Consumes `tx.agent.completed` and updates `compliance_workflows` using optimistic locking (`version = version + 1`):
     - `risk_score < 0.50` -> `AUTO_APPROVED`
     - `0.50 <= risk_score <= 0.85` -> `REQUIRES_HITL_APPROVAL`
     - `risk_score > 0.85` -> `AUTO_REJECTED`
   - Publishes immutable state transition record to `audit.immutable.log`.
5. **Maker-Checker HITL Decision (`POST /api/v1/workflows/{id}/decide`):**
   - Compliance officer approves or rejects transactions in `REQUIRES_HITL_APPROVAL` status, transitioning state to `HITL_APPROVED` or `HITL_REJECTED` and emitting an audit event via the transactional outbox.

---

## 3. Monorepo Directory Structure

aegisflow/
├── SPEC.md
├── AGENTS.md
├── README.md
├── Makefile
├── docker-compose.yml
├── .env.example
├── migrations/
│   └── 001_init_schema.sql
├── deploy/
│   └── prometheus.yml
├── services/
│   ├── gateway-go/
│   │   ├── go.mod
│   │   ├── Dockerfile
│   │   ├── cmd/
│   │   │   └── server/
│   │   │       └── main.go
│   │   └── internal/
│   │       ├── config/
│   │       ├── db/
│   │       ├── api/
│   │       ├── ratelimit/
│   │       ├── idempotency/
│   │       ├── llmproxy/
│   │       ├── outbox/
│   │       ├── workflow/
│   │       └── metrics/
│   └── agent-py/
│       ├── pyproject.toml
│       ├── requirements.txt
│       ├── Dockerfile
│       └── app/
│           ├── main.py
│           ├── config.py
│           ├── schemas.py
│           ├── consumer.py
│           ├── agent.py
│           └── tools.py
└── benchmarks/
    └── loadtest.k6.js

---

## 4. Database Schema (`migrations/001_init_schema.sql`)

CREATE EXTENSION IF NOT EXISTS vector;

-- 1. Core Transactions & Workflow State Machine
CREATE TABLE IF NOT EXISTS compliance_workflows (
    id UUID PRIMARY KEY,
    idempotency_key VARCHAR(128) UNIQUE NOT NULL,
    sender_id VARCHAR(64) NOT NULL,
    receiver_id VARCHAR(64) NOT NULL,
    corridor VARCHAR(16) NOT NULL,
    amount NUMERIC(18, 2) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    remittance_notes TEXT NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'PENDING_AGENT_REVIEW',
    risk_score NUMERIC(4, 3),
    agent_reasoning JSONB,
    reviewer_id VARCHAR(64),
    review_notes TEXT,
    version INT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_workflows_status ON compliance_workflows(status);
CREATE INDEX IF NOT EXISTS idx_workflows_sender ON compliance_workflows(sender_id);

-- 2. Transactional Outbox Table
CREATE TABLE IF NOT EXISTS outbox_events (
    id BIGSERIAL PRIMARY KEY,
    aggregate_id UUID NOT NULL,
    topic VARCHAR(64) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    retry_count INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox_events (created_at) WHERE status = 'PENDING';

-- 3. Semantic Cache for LLM Gateway (pgvector 768 dimensions)
CREATE TABLE IF NOT EXISTS llm_semantic_cache (
    id UUID PRIMARY KEY,
    prompt_hash VARCHAR(64) NOT NULL,
    prompt_text TEXT NOT NULL,
    embedding vector(768) NOT NULL,
    response_json JSONB NOT NULL,
    model_used VARCHAR(64) NOT NULL,
    tokens_saved INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_llm_cache_embedding ON llm_semantic_cache USING hnsw (embedding vector_cosine_ops);

-- 4. Corridor Regulatory Rules for Agent RAG
CREATE TABLE IF NOT EXISTS regulatory_rules (
    id UUID PRIMARY KEY,
    corridor VARCHAR(16) NOT NULL,
    jurisdiction VARCHAR(32) NOT NULL,
    rule_title VARCHAR(128) NOT NULL,
    rule_text TEXT NOT NULL,
    embedding vector(768) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_reg_rules_corridor ON regulatory_rules(corridor);
CREATE INDEX IF NOT EXISTS idx_reg_rules_embedding ON regulatory_rules USING hnsw (embedding vector_cosine_ops);

---

## 5. Detailed API Contracts & Schemas

### 5.1. `POST /api/v1/evaluate-transaction` (`gateway-go`)
- **Headers:**
  - `X-Idempotency-Key: <uuid-or-unique-string>` (Required)
  - `X-Tenant-ID: <tenant-string>` (Optional, defaults to `default-tenant` for rate limiting)
- **Request Body:**
  {
    "sender_id": "USR-99281",
    "receiver_id": "MERCH-8812",
    "corridor": "SG_ID",
    "amount": 45000.00,
    "currency": "SGD",
    "remittance_notes": "Urgent invoice settlement for offshore consulting services split into partial payment"
  }
- **Response (`202 Accepted`):**
  {
    "workflow_id": "550e8400-e29b-41d4-a716-446655440000",
    "status": "PENDING_AGENT_REVIEW",
    "idempotent_replay": false,
    "created_at": "2026-12-20T10:00:00Z"
  }

### 5.2. `GET /api/v1/workflows/{id}` (`gateway-go`)
- Returns full record from `compliance_workflows` including `status`, `risk_score`, `agent_reasoning`, and `version`.

### 5.3. `POST /api/v1/workflows/{id}/decide` (`gateway-go`)
- **Request Body:**
  {
    "reviewer_id": "COMPLIANCE-OFFICER-01",
    "decision": "APPROVE",
    "review_notes": "Verified supporting commercial invoice and KYC documents."
  }
- **Behavior:** Only valid if current status is `REQUIRES_HITL_APPROVAL`. Uses optimistic locking (`WHERE id = $1 AND status = 'REQUIRES_HITL_APPROVAL' AND version = $2`). Writes audit event to `outbox_events` (`topic = 'audit.immutable.log'`).

### 5.4. `POST /internal/v1/llm/chat` (`gateway-go`)
- **Request Body:**
  {
    "tenant_id": "internal-agent",
    "prompt": "Evaluate AML risk for corridor SG_ID...",
    "bypass_cache": false
  }
- **Behavior:**
  1. Checks Redis Lua Token Bucket for `tenant_id` (both RPM and estimated token count).
  2. Generates 768-dim embedding (via Gemini `text-embedding-004` or deterministic hash-based unit vector when `LLM_PROVIDER=mock`).
  3. Queries `llm_semantic_cache` for cosine similarity `1 - (embedding <=> $1) >= 0.92`.
  4. If hit: returns `response_json` immediately with `"cache_hit": true`.
  5. If miss: invokes primary LLM provider through a Circuit Breaker (opens after 5 consecutive failures for 30s, falling back to secondary/mock provider), stores result in `llm_semantic_cache`, and returns `"cache_hit": false`.
- **Response (`200 OK`):**
  {
    "cache_hit": true,
    "model_used": "gemini-2.5-flash",
    "latency_ms": 8,
    "output": {
      "risk_score": 0.72,
      "flags": ["STRUCTURING_SUSPICION", "HIGH_VALUE_CROSS_BORDER"],
      "reasoning": "Transaction nears MAS reporting threshold with structuring keywords in remittance notes.",
      "recommended_action": "REQUIRES_HITL_APPROVAL"
    }
  }

---

## 6. Observability & Prometheus Metrics (`/metrics`)

`gateway-go` must expose Prometheus metrics on `/metrics`:
- `aegis_http_requests_total{method, path, status}` (Counter)
- `aegis_http_request_duration_seconds{method, path}` (Histogram)
- `aegis_semantic_cache_hits_total` (Counter)
- `aegis_semantic_cache_misses_total` (Counter)
- `aegis_ratelimit_rejected_total{tenant_id, reason}` (Counter)
- `aegis_circuit_breaker_state{provider}` (Gauge: 0=Closed, 1=Half-Open, 2=Open)
- `aegis_outbox_events_published_total{topic}` (Counter)
- `aegis_workflow_transitions_total{from_status, to_status}` (Counter)

---

## 7. Infrastructure & Local Execution (`docker-compose.yml` & `Makefile`)

- **Containers in `docker-compose.yml`:**
  1. `postgres`: `pgvector/pgvector:pg16` (Port `5432`, auto-mounts `migrations/001_init_schema.sql` to `/docker-entrypoint-initdb.d/`).
  2. `redis`: `redis:7-alpine` (Port `6379`).
  3. `redpanda`: `docker.redpanda.com/redpandadata/redpanda:latest` (Kafka broker on port `9092`, fast startup, low memory footprint).
  4. `prometheus`: `prom/prometheus:latest` (Port `9090`).
  5. `gateway-go`: Built from `services/gateway-go/Dockerfile` (Port `8080`).
  6. `agent-py`: Built from `services/agent-py/Dockerfile` (Port `8000` for health/metrics).
- **Makefile Targets:**
  - `make up`: Starts all infrastructure and services via Docker Compose.
  - `make down`: Tears down containers and volumes.
  - `make seed`: Seeds sample MAS/BNM/HKMA AML regulatory rules into `regulatory_rules`.
  - `make test`: Runs Go unit tests and Python pytest suite.
  - `make loadtest`: Runs `k6 run benchmarks/loadtest.k6.js`.