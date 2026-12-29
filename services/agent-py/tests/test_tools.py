from __future__ import annotations

import asyncio
import uuid
from decimal import Decimal

import pytest

from app.config import DEFAULT_FX_RATES
from app.embeddings import EmbeddingError, MockEmbedder
from app.errors import EvaluationError, UnsupportedCurrencyError
from app.tools import RegulatoryTool, VelocityTool, to_usd_cents
from app.embeddings import vector_literal


def test_usd_conversion_uses_decimal_rounding():
    assert to_usd_cents(Decimal("45000.00"), "SGD", DEFAULT_FX_RATES) == 3_330_000
    assert to_usd_cents(Decimal("100"), "USD", DEFAULT_FX_RATES) == 10_000
    assert to_usd_cents(Decimal("0.01"), "SGD", DEFAULT_FX_RATES) == 1  # 0.0074 USD -> 0.74c -> 1c


def test_unknown_currency_is_non_retryable():
    with pytest.raises(UnsupportedCurrencyError) as info:
        to_usd_cents(Decimal("1"), "XYZ", DEFAULT_FX_RATES)
    assert info.value.retryable is False


# --------------------------------------------------------------- velocity (real Redis)


async def test_velocity_accumulates_per_sender(redis_client, event_factory):
    tool = VelocityTool(redis_client, DEFAULT_FX_RATES, window_seconds=86400)
    sender = f"TEST-{uuid.uuid4().hex[:8]}"

    first = await tool.check(event_factory(sender_id=sender, amount=Decimal("1000.00"), currency="USD"))
    second = await tool.check(event_factory(sender_id=sender, amount=Decimal("2500.50"), currency="USD"))
    other = await tool.check(event_factory(sender_id=f"TEST-{uuid.uuid4().hex[:8]}", amount=Decimal("5.00"), currency="USD"))

    assert (first.tx_count_24h, first.volume_usd_24h, first.newly_recorded) == (1, Decimal("1000.00"), True)
    assert (second.tx_count_24h, second.volume_usd_24h) == (2, Decimal("3500.50"))
    assert second.current_amount_usd == Decimal("2500.50")
    assert (other.tx_count_24h, other.volume_usd_24h) == (1, Decimal("5.00"))


async def test_velocity_is_idempotent_for_redelivered_events(redis_client, event_factory):
    tool = VelocityTool(redis_client, DEFAULT_FX_RATES, window_seconds=86400)
    event = event_factory(sender_id=f"TEST-{uuid.uuid4().hex[:8]}", amount=Decimal("700.00"), currency="USD")

    first = await tool.check(event)
    replay = await tool.check(event)

    assert first.newly_recorded is True and replay.newly_recorded is False
    assert replay.tx_count_24h == 1
    assert replay.volume_usd_24h == Decimal("700.00")


async def test_velocity_concurrent_updates_are_atomic(redis_client, event_factory):
    tool = VelocityTool(redis_client, DEFAULT_FX_RATES, window_seconds=86400)
    sender = f"TEST-{uuid.uuid4().hex[:8]}"
    events = [event_factory(sender_id=sender, amount=Decimal("10.00"), currency="USD") for _ in range(50)]

    results = await asyncio.gather(*(tool.check(e) for e in events))

    assert sorted(r.tx_count_24h for r in results) == list(range(1, 51))
    assert max(r.volume_usd_24h for r in results) == Decimal("500.00")


async def test_velocity_window_slides(redis_client, event_factory):
    tool = VelocityTool(redis_client, DEFAULT_FX_RATES, window_seconds=1)
    sender = f"TEST-{uuid.uuid4().hex[:8]}"

    await tool.check(event_factory(sender_id=sender, amount=Decimal("50.00"), currency="USD"))
    await asyncio.sleep(1.2)
    later = await tool.check(event_factory(sender_id=sender, amount=Decimal("20.00"), currency="USD"))

    assert (later.tx_count_24h, later.volume_usd_24h) == (1, Decimal("20.00"))


async def test_velocity_redis_failure_is_retryable(event_factory):
    from redis.asyncio import Redis

    dead = Redis.from_url("redis://127.0.0.1:1/0", socket_connect_timeout=0.2)
    tool = VelocityTool(dead, DEFAULT_FX_RATES, window_seconds=60)
    with pytest.raises(EvaluationError) as info:
        await tool.check(event_factory())
    assert info.value.retryable is True
    await dead.aclose()


# ------------------------------------------------------- regulatory lookup (real Postgres)


async def _insert_rule(pool, corridor: str, title: str, text: str) -> uuid.UUID:
    rule_id = uuid.uuid4()
    emb = await MockEmbedder().embed(f"{corridor} {title} {text}")
    async with pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO regulatory_rules (id, corridor, jurisdiction, rule_title, rule_text, embedding) "
            "VALUES ($1,$2,'MAS',$3,$4,$5::text::vector)",
            rule_id, corridor, title, text, vector_literal(emb),
        )
    return rule_id


async def test_regulatory_lookup_filters_by_corridor_and_ranks(pg_pool, event_factory):
    struct_id = await _insert_rule(pg_pool, "SG_ID", "Structuring", "split payments offshore consulting invoice structuring")
    await _insert_rule(pg_pool, "SG_ID", "Weather", "sunny forecast umbrella rainfall")
    await _insert_rule(pg_pool, "HK_SG", "Other corridor", "split payments offshore consulting invoice structuring")

    tool = RegulatoryTool(pg_pool, MockEmbedder(), top_k=2)
    rules = await tool.lookup(event_factory(corridor="SG_ID"))

    assert [r.corridor for r in rules] == ["SG_ID", "SG_ID"]
    assert rules[0].id == struct_id
    assert rules[0].similarity is not None and rules[0].similarity > rules[1].similarity


async def test_regulatory_lookup_respects_top_k_and_empty_corridor(pg_pool, event_factory):
    for i in range(4):
        await _insert_rule(pg_pool, "MY_SG", f"Rule {i}", f"text {i}")

    assert len(await RegulatoryTool(pg_pool, MockEmbedder(), top_k=3).lookup(event_factory(corridor="MY_SG"))) == 3
    assert await RegulatoryTool(pg_pool, MockEmbedder(), top_k=3).lookup(event_factory(corridor="ZZ_ZZ")) == []


class BrokenEmbedder:
    async def embed(self, text: str) -> list[float]:
        raise EmbeddingError("down")

    async def aclose(self) -> None:
        return None


async def test_regulatory_lookup_degrades_to_unranked_when_embedding_fails(pg_pool, event_factory):
    await _insert_rule(pg_pool, "SG_ID", "A rule", "something")
    rules = await RegulatoryTool(pg_pool, BrokenEmbedder(), top_k=3).lookup(event_factory(corridor="SG_ID"))
    assert len(rules) == 1
    assert rules[0].similarity is None


async def test_regulatory_lookup_database_failure_is_retryable(event_factory):
    import asyncpg

    class DeadPool:
        def acquire(self):
            raise asyncpg.PostgresConnectionError("db down")

    with pytest.raises(EvaluationError) as info:
        await RegulatoryTool(DeadPool(), MockEmbedder(), top_k=3).lookup(event_factory())  # type: ignore[arg-type]
    assert info.value.retryable is True
