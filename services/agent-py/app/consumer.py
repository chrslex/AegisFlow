"""Kafka plumbing: consume tx.evaluation.requested, emit tx.agent.completed / tx.evaluation.dlq."""

from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass

import structlog
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from pydantic import ValidationError

from app.agent import Evaluator
from app.errors import EvaluationError
from app.llm_client import GatewayError
from app.metrics import (
    DLQ_PUBLISHED,
    EVALUATION_DURATION,
    EVALUATIONS,
    EVENTS_CONSUMED,
    IN_FLIGHT,
    RETRIES,
)
from app.schemas import EvaluationDLQEvent, EvaluationRequestedEvent

log = structlog.get_logger()


@dataclass(frozen=True, slots=True)
class SourceRecord:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes


@dataclass(frozen=True, slots=True)
class Outbound:
    topic: str
    key: bytes
    value: bytes


class MessageProcessor:
    """Turns one inbound message into exactly one outbound message.

    Never raises for per-message problems: a bad payload, a non-retryable
    failure, or `max_attempts` consecutive failures all end in a DLQ message.
    This is deliberately independent of Kafka so it can be tested directly.
    """

    def __init__(
        self,
        evaluator: Evaluator,
        *,
        completed_topic: str,
        dlq_topic: str,
        max_attempts: int,
        backoff_seconds: float,
        backoff_max_seconds: float,
    ) -> None:
        self._evaluator = evaluator
        self._completed_topic = completed_topic
        self._dlq_topic = dlq_topic
        self._max_attempts = max_attempts
        self._backoff = backoff_seconds
        self._backoff_max = backoff_max_seconds

    async def process(self, record: SourceRecord) -> Outbound:
        EVENTS_CONSUMED.inc()
        try:
            event = EvaluationRequestedEvent.model_validate_json(record.value)
        except ValidationError as exc:
            EVALUATIONS.labels(outcome="invalid_payload").inc()
            log.error("invalid evaluation request", offset=record.offset, partition=record.partition, errors=exc.error_count())
            return self._dead_letter(record, None, exc, attempts=0, detail=_summarise(exc))

        structlog.contextvars.bind_contextvars(workflow_id=str(event.workflow_id))
        start = time.perf_counter()
        IN_FLIGHT.inc()
        try:
            return await self._evaluate_with_retries(record, event)
        finally:
            IN_FLIGHT.dec()
            EVALUATION_DURATION.observe(time.perf_counter() - start)
            structlog.contextvars.unbind_contextvars("workflow_id")

    async def _evaluate_with_retries(self, record: SourceRecord, event: EvaluationRequestedEvent) -> Outbound:
        last_error: Exception | None = None
        attempt = 0
        for attempt in range(1, self._max_attempts + 1):
            try:
                result = await self._evaluator.evaluate(event, attempt)
            except Exception as exc:  # noqa: BLE001 - every failure must end in a disposition
                last_error = exc
                if not _is_retryable(exc):
                    log.error("evaluation failed permanently", error=str(exc), error_type=type(exc).__name__)
                    break
                if attempt < self._max_attempts:
                    RETRIES.inc()
                    delay = max(self._delay(attempt), _retry_after(exc))
                    log.warning("evaluation attempt failed; retrying", attempt=attempt, delay=round(delay, 2), error=str(exc))
                    await asyncio.sleep(delay)
                continue

            EVALUATIONS.labels(outcome="completed").inc()
            log.info("evaluation completed", risk_score=result.risk_score, action=result.recommended_action, attempts=attempt)
            return Outbound(
                topic=self._completed_topic,
                key=str(event.workflow_id).encode(),
                value=result.model_dump_json().encode(),
            )

        assert last_error is not None
        EVALUATIONS.labels(outcome="dead_lettered").inc()
        log.error("evaluation dead-lettered", attempts=attempt, error=str(last_error))
        return self._dead_letter(record, event, last_error, attempts=attempt, detail=str(last_error))

    def _delay(self, attempt: int) -> float:
        base = min(self._backoff * (2 ** (attempt - 1)), self._backoff_max)
        return base * random.uniform(0.75, 1.25)

    def _dead_letter(
        self,
        record: SourceRecord,
        event: EvaluationRequestedEvent | None,
        exc: Exception,
        *,
        attempts: int,
        detail: str,
    ) -> Outbound:
        error_type = type(exc).__name__
        DLQ_PUBLISHED.labels(error_type=error_type).inc()
        dlq = EvaluationDLQEvent(
            workflow_id=event.workflow_id if event else None,
            source_topic=record.topic,
            source_partition=record.partition,
            source_offset=record.offset,
            error_type=error_type,
            error=detail[:2000],
            attempts=attempts,
            original_payload=record.value.decode(errors="replace"),
        )
        key = record.key or (str(event.workflow_id).encode() if event else b"")
        return Outbound(topic=self._dlq_topic, key=key, value=dlq.model_dump_json().encode())


def _is_retryable(exc: Exception) -> bool:
    if isinstance(exc, GatewayError | EvaluationError):
        return exc.retryable
    return True  # unknown failures are assumed transient until retries run out


def _retry_after(exc: Exception) -> float:
    return exc.retry_after or 0.0 if isinstance(exc, GatewayError) else 0.0


def _summarise(exc: ValidationError) -> str:
    return "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors()[:10])


class AgentConsumer:
    """Polls Kafka, evaluates messages concurrently, publishes results, then commits.

    Offsets are committed manually and only after the outbound message for every
    record below them has been acknowledged by the broker (acks=all, idempotent
    producer). A crash therefore re-evaluates rather than loses a transaction;
    re-evaluation is safe because velocity updates and the gateway's state
    transition are both idempotent.
    """

    def __init__(
        self,
        *,
        brokers: list[str],
        topic: str,
        group_id: str,
        processor: MessageProcessor,
        concurrency: int,
    ) -> None:
        self._topic = topic
        self._processor = processor
        self._sem = asyncio.Semaphore(concurrency)
        self._max_records = concurrency * 2
        self.ready = asyncio.Event()
        self._consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=brokers,
            group_id=group_id,
            client_id="agent-py",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_interval_ms=600_000,
        )
        self._producer = AIOKafkaProducer(
            bootstrap_servers=brokers,
            client_id="agent-py-producer",
            acks="all",
            enable_idempotence=True,
            linger_ms=5,
        )

    async def start(self) -> None:
        await self._producer.start()
        await self._consumer.start()
        self.ready.set()
        log.info("kafka consumer started", topic=self._topic)

    async def stop(self) -> None:
        self.ready.clear()
        await self._consumer.stop()
        await self._producer.stop()

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            batch = await self._consumer.getmany(timeout_ms=1000, max_records=self._max_records)
            if not batch:
                continue

            failed_at: dict[TopicPartition, int] = {}
            tasks = [
                asyncio.create_task(self._handle(tp, msg, failed_at))
                for tp, msgs in batch.items()
                for msg in msgs
            ]
            await asyncio.gather(*tasks)

            offsets: dict[TopicPartition, int] = {}
            for tp, msgs in batch.items():
                if tp in failed_at:
                    # Replay from the first failure; later records of this
                    # partition are re-evaluated (idempotent).
                    offsets[tp] = failed_at[tp]
                    self._consumer.seek(tp, failed_at[tp])
                else:
                    offsets[tp] = msgs[-1].offset + 1
            await self._consumer.commit({tp: off for tp, off in offsets.items()})

            if failed_at:
                log.error("some results could not be published; will retry", partitions=len(failed_at))
                await asyncio.sleep(1.0)

    async def _handle(self, tp: TopicPartition, msg, failed_at: dict[TopicPartition, int]) -> None:  # noqa: ANN001
        async with self._sem:
            record = SourceRecord(topic=msg.topic, partition=msg.partition, offset=msg.offset, key=msg.key, value=msg.value)
            try:
                out = await self._processor.process(record)
                await self._producer.send_and_wait(out.topic, value=out.value, key=out.key)
            except Exception as exc:  # noqa: BLE001
                log.error("failed to dispose of message", partition=tp.partition, offset=msg.offset, error=str(exc))
                failed_at[tp] = min(failed_at.get(tp, msg.offset), msg.offset)
