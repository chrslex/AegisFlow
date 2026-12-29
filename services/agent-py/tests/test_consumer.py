from __future__ import annotations

import json
import uuid

import pytest

from app.consumer import MessageProcessor, SourceRecord
from app.errors import EvaluationError, UnsupportedCurrencyError
from app.llm_client import GatewayError
from app.metrics import DLQ_PUBLISHED, EVALUATIONS
from tests.test_agent import FakeGateway, make_agent


def record(event=None, value: bytes | None = None) -> SourceRecord:
    if value is None:
        value = event.model_dump_json().encode()
    return SourceRecord(topic="tx.evaluation.requested", partition=2, offset=41, key=b"k", value=value)


class ScriptedEvaluator:
    """Fails with the given exceptions in order, then delegates to a real agent."""

    def __init__(self, failures: list[Exception], event_factory) -> None:
        self.failures = list(failures)
        self.calls = 0
        self.attempts_seen: list[int] = []
        self._agent = make_agent(FakeGateway())

    async def evaluate(self, event, attempts: int):
        self.calls += 1
        self.attempts_seen.append(attempts)
        if self.failures:
            raise self.failures.pop(0)
        return await self._agent.evaluate(event, attempts)


def processor(evaluator, max_attempts: int = 3) -> MessageProcessor:
    return MessageProcessor(
        evaluator, completed_topic="tx.agent.completed", dlq_topic="tx.evaluation.dlq",
        max_attempts=max_attempts, backoff_seconds=0, backoff_max_seconds=0,
    )


async def test_success_emits_completed_event_keyed_by_workflow(event_factory):
    event = event_factory()
    ev = ScriptedEvaluator([], event_factory)
    out = await processor(ev).process(record(event))

    assert out.topic == "tx.agent.completed"
    assert out.key == str(event.workflow_id).encode()
    body = json.loads(out.value)
    assert body["workflow_id"] == str(event.workflow_id)
    assert body["attempts"] == 1
    assert ev.calls == 1


async def test_transient_failures_are_retried_then_succeed(event_factory):
    event = event_factory()
    ev = ScriptedEvaluator([GatewayError("503", retryable=True), EvaluationError("redis blip")], event_factory)
    out = await processor(ev).process(record(event))

    assert out.topic == "tx.agent.completed"
    assert json.loads(out.value)["attempts"] == 3
    assert ev.attempts_seen == [1, 2, 3]


async def test_dead_letter_after_three_failed_attempts(event_factory):
    event = event_factory()
    ev = ScriptedEvaluator([GatewayError("down", retryable=True)] * 3, event_factory)
    before = DLQ_PUBLISHED.labels(error_type="GatewayError")._value.get()
    out = await processor(ev).process(record(event))

    assert out.topic == "tx.evaluation.dlq"
    assert ev.calls == 3
    body = json.loads(out.value)
    assert body["workflow_id"] == str(event.workflow_id)
    assert body["attempts"] == 3
    assert body["error_type"] == "GatewayError"
    assert (body["source_partition"], body["source_offset"]) == (2, 41)
    assert json.loads(body["original_payload"])["workflow_id"] == str(event.workflow_id)
    assert DLQ_PUBLISHED.labels(error_type="GatewayError")._value.get() == before + 1


async def test_non_retryable_failure_goes_straight_to_dlq(event_factory):
    ev = ScriptedEvaluator([UnsupportedCurrencyError("no FX rate for XYZ")], event_factory)
    out = await processor(ev).process(record(event_factory()))

    assert out.topic == "tx.evaluation.dlq"
    assert ev.calls == 1
    assert json.loads(out.value)["attempts"] == 1


async def test_gateway_4xx_is_not_retried(event_factory):
    ev = ScriptedEvaluator([GatewayError("bad request", retryable=False)], event_factory)
    out = await processor(ev).process(record(event_factory()))
    assert out.topic == "tx.evaluation.dlq" and ev.calls == 1


async def test_unexpected_exception_is_retried(event_factory):
    ev = ScriptedEvaluator([RuntimeError("boom")], event_factory)
    out = await processor(ev).process(record(event_factory()))
    assert out.topic == "tx.agent.completed" and ev.calls == 2


@pytest.mark.parametrize("payload", [b"not json", b"{}", b'{"event_type":"tx.evaluation.requested"}'])
async def test_invalid_payload_goes_to_dlq_without_evaluating(payload, event_factory):
    ev = ScriptedEvaluator([], event_factory)
    out = await processor(ev).process(record(value=payload))

    assert ev.calls == 0
    assert out.topic == "tx.evaluation.dlq"
    body = json.loads(out.value)
    assert body["workflow_id"] is None
    assert body["attempts"] == 0
    assert body["error_type"] == "ValidationError"
    assert body["original_payload"] == payload.decode()


async def test_retry_after_from_gateway_is_honoured(event_factory, monkeypatch):
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr("app.consumer.asyncio.sleep", fake_sleep)
    ev = ScriptedEvaluator([GatewayError("rate limited", retryable=True, retry_after=4.0)], event_factory)
    await processor(ev).process(record(event_factory()))
    assert sleeps == [4.0]


async def test_outcome_metrics(event_factory):
    done = EVALUATIONS.labels(outcome="completed")._value.get()
    await processor(ScriptedEvaluator([], event_factory)).process(record(event_factory()))
    assert EVALUATIONS.labels(outcome="completed")._value.get() == done + 1
