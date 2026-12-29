"""Deterministic tools the agent runs before calling the LLM."""

from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal
from typing import TYPE_CHECKING

import asyncpg
import structlog
from redis.asyncio import Redis

from app.embeddings import Embedder, EmbeddingError, vector_literal
from app.errors import EvaluationError, UnsupportedCurrencyError
from app.schemas import EvaluationRequestedEvent, RegulatoryRule, VelocityMetrics

if TYPE_CHECKING:
    from collections.abc import Mapping

log = structlog.get_logger()

# Sliding-window velocity counter, evaluated atomically on the Redis server.
#
# The window is a sorted set scored by arrival time (Redis TIME) whose members are
# "<workflow_id>|<usd_cents>". ZADD NX makes the update idempotent: a redelivered
# or retried event is recorded once and never double counts. Returns
# {newly_added, tx_count, total_usd_cents} for the window including this event.
VELOCITY_LUA = """
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local window_ms = tonumber(ARGV[1])

redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now_ms - window_ms)
local added = redis.call('ZADD', KEYS[1], 'NX', now_ms, ARGV[2])
redis.call('PEXPIRE', KEYS[1], window_ms + 60000)

local members = redis.call('ZRANGE', KEYS[1], 0, -1)
local total = 0
for _, m in ipairs(members) do
  local cents = string.match(m, '|(%d+)$')
  if cents then total = total + tonumber(cents) end
end
return {added, #members, total}
"""


def to_usd_cents(amount: Decimal, currency: str, fx_rates: Mapping[str, Decimal]) -> int:
    rate = fx_rates.get(currency)
    if rate is None:
        raise UnsupportedCurrencyError(f"no FX rate configured for currency {currency}")
    return int((amount * rate * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _cents_to_decimal(cents: int) -> Decimal:
    return (Decimal(cents) / 100).quantize(Decimal("0.01"))


class VelocityTool:
    def __init__(self, redis: Redis, fx_rates: Mapping[str, Decimal], window_seconds: int) -> None:
        self._script = redis.register_script(VELOCITY_LUA)
        self._fx = fx_rates
        self._window_ms = window_seconds * 1000

    async def check(self, event: EvaluationRequestedEvent) -> VelocityMetrics:
        cents = to_usd_cents(event.amount, event.currency, self._fx)
        member = f"{event.workflow_id}|{cents}"
        key = f"aegis:velocity:{{{event.sender_id}}}"
        try:
            added, count, total_cents = await self._script(keys=[key], args=[self._window_ms, member])
        except Exception as exc:  # redis errors are transient infrastructure failures
            raise EvaluationError(f"velocity check failed: {exc}") from exc

        return VelocityMetrics(
            window_hours=self._window_ms // 3_600_000,
            tx_count_24h=int(count),
            volume_usd_24h=_cents_to_decimal(int(total_cents)),
            current_amount_usd=_cents_to_decimal(cents),
            newly_recorded=bool(added),
        )


class RegulatoryTool:
    """RAG lookup over regulatory_rules for the transaction's corridor."""

    def __init__(self, pool: asyncpg.Pool, embedder: Embedder, top_k: int) -> None:
        self._pool = pool
        self._embedder = embedder
        self._top_k = top_k

    async def lookup(self, event: EvaluationRequestedEvent) -> list[RegulatoryRule]:
        query_text = f"{event.corridor} {event.currency} {event.remittance_notes}"
        try:
            embedding: list[float] | None = await self._embedder.embed(query_text)
        except EmbeddingError as exc:
            # Rules are corridor-scoped, so unranked rules are still relevant.
            log.warning("embedding unavailable; returning unranked corridor rules", error=str(exc))
            embedding = None

        try:
            async with self._pool.acquire() as conn:
                if embedding is not None:
                    rows = await conn.fetch(
                        """
                        SELECT id, corridor, jurisdiction, rule_title, rule_text,
                               1 - (embedding <=> $2::text::vector) AS similarity
                        FROM regulatory_rules
                        WHERE corridor = $1
                        ORDER BY embedding <=> $2::text::vector
                        LIMIT $3
                        """,
                        event.corridor,
                        vector_literal(embedding),
                        self._top_k,
                    )
                else:
                    rows = await conn.fetch(
                        """
                        SELECT id, corridor, jurisdiction, rule_title, rule_text, NULL::float8 AS similarity
                        FROM regulatory_rules
                        WHERE corridor = $1
                        ORDER BY jurisdiction, rule_title
                        LIMIT $2
                        """,
                        event.corridor,
                        self._top_k,
                    )
        except (asyncpg.PostgresError, OSError) as exc:
            raise EvaluationError(f"regulatory lookup failed: {exc}") from exc

        return [
            RegulatoryRule(
                id=r["id"],
                corridor=r["corridor"],
                jurisdiction=r["jurisdiction"],
                rule_title=r["rule_title"],
                rule_text=r["rule_text"],
                similarity=float(r["similarity"]) if r["similarity"] is not None else None,
            )
            for r in rows
        ]
