from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio
from redis.asyncio import Redis

from app.schemas import EvaluationRequestedEvent

MIGRATIONS = Path(__file__).resolve().parents[3] / "migrations"


def make_event(**overrides) -> EvaluationRequestedEvent:
    data = {
        "event_id": uuid.uuid4(),
        "event_type": "tx.evaluation.requested",
        "workflow_id": uuid.uuid4(),
        "tenant_id": "default-tenant",
        "idempotency_key": f"key-{uuid.uuid4()}",
        "sender_id": f"USR-{uuid.uuid4().hex[:8]}",
        "receiver_id": "MERCH-8812",
        "corridor": "SG_ID",
        "amount": Decimal("45000.00"),
        "currency": "SGD",
        "remittance_notes": "Urgent invoice settlement for offshore consulting services split into partial payment",
        "created_at": datetime.now(UTC),
    }
    data.update(overrides)
    return EvaluationRequestedEvent(**data)


@pytest.fixture
def event_factory():
    return make_event


@pytest_asyncio.fixture
async def redis_client() -> AsyncIterator[Redis]:
    url = os.environ.get("TEST_REDIS_URL")
    if not url:
        pytest.skip("TEST_REDIS_URL not set")
    client = Redis.from_url(url)
    try:
        await client.ping()
    except Exception as exc:  # noqa: BLE001
        await client.aclose()
        pytest.skip(f"redis unavailable: {exc}")
    yield client
    async for key in client.scan_iter("aegis:velocity:*"):
        if b"TEST-" in key:
            await client.delete(key)
    await client.aclose()


@pytest_asyncio.fixture
async def pg_pool() -> AsyncIterator[asyncpg.Pool]:
    """Pool whose search_path points at a private schema containing the migrated tables."""
    dsn = os.environ.get("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL not set")
    schema = f"agent_test_{uuid.uuid4().hex[:10]}"
    admin = await asyncpg.connect(dsn)
    await admin.execute(f"CREATE SCHEMA {schema}")
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4, server_settings={"search_path": f"{schema}, public"})
    async with pool.acquire() as conn:
        for path in sorted(MIGRATIONS.glob("*.sql")):
            await conn.execute(path.read_text())
    yield pool
    await pool.close()
    await admin.execute(f"DROP SCHEMA {schema} CASCADE")
    await admin.close()
