"""Strict Pydantic v2 models for every payload that crosses a process boundary."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

NonEmptyStr = Annotated[str, StringConstraints(min_length=1, strip_whitespace=True)]

RecommendedAction = Literal["AUTO_APPROVED", "REQUIRES_HITL_APPROVAL", "AUTO_REJECTED"]


def _utcnow() -> datetime:
    return datetime.now(UTC)


class _Strict(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)


class _Tolerant(BaseModel):
    """Inbound events ignore unknown fields so the producer can add new ones."""

    model_config = ConfigDict(strict=True, extra="ignore", frozen=True)


# --------------------------------------------------------------------------- inbound


class EvaluationRequestedEvent(_Tolerant):
    event_id: UUID
    event_type: Literal["tx.evaluation.requested"]
    workflow_id: UUID
    tenant_id: NonEmptyStr
    idempotency_key: NonEmptyStr
    sender_id: NonEmptyStr
    receiver_id: NonEmptyStr
    corridor: NonEmptyStr
    amount: Decimal = Field(gt=0, max_digits=18, decimal_places=2)
    currency: Annotated[str, StringConstraints(pattern=r"^[A-Z]{3}$")]
    remittance_notes: str
    created_at: datetime


# ------------------------------------------------------------------------- tool output


class VelocityMetrics(_Strict):
    window_hours: int
    tx_count_24h: int = Field(ge=1)
    volume_usd_24h: Decimal = Field(ge=0)
    current_amount_usd: Decimal = Field(ge=0)
    newly_recorded: bool


class RegulatoryRule(_Strict):
    id: UUID
    corridor: str
    jurisdiction: str
    rule_title: str
    rule_text: str
    similarity: float | None = None


# --------------------------------------------------------------- gateway (LLM) contract


class LLMRiskAssessment(_Strict):
    risk_score: float = Field(ge=0.0, le=1.0)
    flags: list[str]
    reasoning: NonEmptyStr
    recommended_action: RecommendedAction


class GatewayChatResponse(_Strict):
    cache_hit: bool
    model_used: NonEmptyStr
    latency_ms: int = Field(ge=0)
    output: LLMRiskAssessment


# -------------------------------------------------------------------------- outbound


class RuleReference(_Strict):
    id: UUID
    jurisdiction: str
    rule_title: str
    similarity: float | None


class LLMTrace(_Strict):
    model_used: str
    cache_hit: bool
    latency_ms: int


class AgentReasoning(_Strict):
    """Stored verbatim in compliance_workflows.agent_reasoning (JSONB)."""

    reasoning: str
    flags: list[str]
    velocity: VelocityMetrics
    regulatory_rules: list[RuleReference]
    llm: LLMTrace
    evaluated_at: datetime
    agent_version: str


class AgentCompletedEvent(_Strict):
    event_id: UUID = Field(default_factory=uuid4)
    event_type: Literal["tx.agent.completed"] = "tx.agent.completed"
    request_event_id: UUID
    workflow_id: UUID
    tenant_id: str
    # Rounded to the three decimals of NUMERIC(4,3); the gateway applies the
    # 0.50 / 0.85 thresholds to exactly this value.
    risk_score: float = Field(ge=0.0, le=1.0)
    recommended_action: RecommendedAction
    flags: list[str]
    reasoning: str
    agent_reasoning: AgentReasoning
    attempts: int = Field(ge=1)
    completed_at: datetime = Field(default_factory=_utcnow)

    @field_validator("risk_score")
    @classmethod
    def _three_decimals(cls, v: float) -> float:
        if round(v, 3) != v:
            raise ValueError("risk_score must have at most 3 decimal places")
        return v


class EvaluationDLQEvent(_Strict):
    event_id: UUID = Field(default_factory=uuid4)
    event_type: Literal["tx.evaluation.dlq"] = "tx.evaluation.dlq"
    workflow_id: UUID | None
    source_topic: str
    source_partition: int
    source_offset: int
    error_type: str
    error: str
    attempts: int = Field(ge=0)
    # Raw original message, kept as text so it can be inspected and replayed.
    original_payload: str
    failed_at: datetime = Field(default_factory=_utcnow)
