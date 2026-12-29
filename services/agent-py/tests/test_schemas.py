import json
import uuid
from decimal import Decimal

import pytest
from pydantic import ValidationError

from app.schemas import AgentCompletedEvent, EvaluationRequestedEvent

VALID = {
    "event_id": "4608c16e-8655-4fd6-a1b9-7b9cc77980db",
    "event_type": "tx.evaluation.requested",
    "workflow_id": "01a2c087-07d5-7e6b-b53a-24d78e5bcb4a",
    "tenant_id": "default-tenant",
    "idempotency_key": "k1",
    "sender_id": "USR-1",
    "receiver_id": "MERCH-1",
    "corridor": "MY_SG",
    "amount": "12500.50",
    "currency": "MYR",
    "remittance_notes": "consulting",
    "created_at": "2026-12-29T06:40:04.565644Z",
    "unknown_future_field": 1,
}


def parse(**overrides) -> EvaluationRequestedEvent:
    return EvaluationRequestedEvent.model_validate_json(json.dumps({**VALID, **overrides}))


def test_parses_gateway_payload_and_ignores_unknown_fields():
    ev = parse()
    assert ev.amount == Decimal("12500.50")
    assert ev.corridor == "MY_SG"
    assert ev.created_at.tzinfo is not None


@pytest.mark.parametrize(
    "override",
    [
        {"amount": "0.00"},
        {"amount": "-5.00"},
        {"amount": "1.234"},
        {"currency": "sgd"},
        {"event_type": "something.else"},
        {"workflow_id": "not-a-uuid"},
        {"sender_id": "  "},
        {"created_at": "yesterday"},
    ],
)
def test_rejects_invalid_requests(override):
    with pytest.raises(ValidationError):
        parse(**override)


def test_rejects_missing_field():
    data = {k: v for k, v in VALID.items() if k != "corridor"}
    with pytest.raises(ValidationError):
        EvaluationRequestedEvent.model_validate_json(json.dumps(data))


async def test_completed_event_contract_for_gateway(event_factory):
    from tests.test_agent import FakeGateway, make_agent

    event = event_factory()
    result = await make_agent(FakeGateway()).evaluate(event, attempts=2)
    payload = json.loads(result.model_dump_json())

    # fields the Go consumer reads
    assert payload["event_type"] == "tx.agent.completed"
    assert payload["workflow_id"] == str(event.workflow_id)
    assert isinstance(payload["risk_score"], float)
    assert isinstance(payload["agent_reasoning"], dict)
    assert uuid.UUID(payload["request_event_id"]) == event.event_id
    assert payload["attempts"] == 2
    assert {"velocity", "regulatory_rules", "llm", "flags", "reasoning"} <= payload["agent_reasoning"].keys()


def test_risk_score_must_have_three_decimals():
    base = dict(
        request_event_id=uuid.uuid4(), workflow_id=uuid.uuid4(), tenant_id="t", recommended_action="AUTO_APPROVED",
        flags=[], reasoning="r", attempts=1,
    )
    with pytest.raises(ValidationError):
        AgentCompletedEvent(risk_score=0.12345, agent_reasoning=None, **base)  # type: ignore[arg-type]
