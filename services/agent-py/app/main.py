from __future__ import annotations

import asyncio
import signal

import asyncpg
import structlog
from aiohttp import web
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis

from app.agent import ComplianceAgent
from app.config import Settings
from app.consumer import AgentConsumer, MessageProcessor
from app.embedder_factory import build_embedder
from app.llm_client import GatewayClient
from app.logging_setup import configure_logging
from app.tools import RegulatoryTool, VelocityTool

log = structlog.get_logger()


def build_health_app(redis: Redis, pool: asyncpg.Pool, consumer: AgentConsumer) -> web.Application:
    async def healthz(_: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def readyz(_: web.Request) -> web.Response:
        try:
            await redis.ping()
            async with pool.acquire() as conn:
                await conn.fetchval("SELECT 1")
        except Exception as exc:  # noqa: BLE001
            log.warning("readiness check failed", error=str(exc))
            return web.json_response({"status": "unavailable"}, status=503)
        if not consumer.ready.is_set():
            return web.json_response({"status": "consumer not started"}, status=503)
        return web.json_response({"status": "ready"})

    async def metrics(_: web.Request) -> web.Response:
        return web.Response(body=generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})

    app = web.Application()
    app.add_routes([web.get("/healthz", healthz), web.get("/readyz", readyz), web.get("/metrics", metrics)])
    return app


async def run() -> None:
    settings = Settings()
    configure_logging(settings.log_level)

    redis = Redis.from_url(settings.redis_url, decode_responses=False)
    pool = await asyncpg.create_pool(settings.database_url, min_size=1, max_size=settings.db_pool_max, command_timeout=10)
    embedder = build_embedder(settings)
    gateway = GatewayClient(
        settings.gateway_url, settings.gateway_tenant_id, settings.gateway_timeout_seconds, settings.agent_bypass_cache
    )

    agent = ComplianceAgent(
        VelocityTool(redis, settings.fx_rates_json, settings.velocity_window_seconds),
        RegulatoryTool(pool, embedder, settings.regulatory_top_k),
        gateway,
    )
    processor = MessageProcessor(
        agent,
        completed_topic=settings.topic_completed,
        dlq_topic=settings.topic_dlq,
        max_attempts=settings.max_attempts,
        backoff_seconds=settings.retry_backoff_seconds,
        backoff_max_seconds=settings.retry_backoff_max_seconds,
    )
    consumer = AgentConsumer(
        brokers=settings.kafka_bootstrap,
        topic=settings.topic_requested,
        group_id=settings.consumer_group,
        processor=processor,
        concurrency=settings.agent_concurrency,
    )

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    runner = web.AppRunner(build_health_app(redis, pool, consumer), access_log=None)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", settings.port).start()
    log.info("agent started", port=settings.port, llm_provider=settings.llm_provider, concurrency=settings.agent_concurrency)

    await consumer.start()
    try:
        await consumer.run(stop)
    finally:
        log.info("shutting down")
        await consumer.stop()
        await runner.cleanup()
        await gateway.aclose()
        await embedder.aclose()
        await pool.close()
        await redis.aclose()
        log.info("shutdown complete")


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
