-- AegisFlow Initial Database Schema
-- Source of Truth: SPEC.md Section 4
-- Requires: PostgreSQL 16 with pgvector extension (pgvector/pgvector:pg16)

BEGIN;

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

COMMIT;
