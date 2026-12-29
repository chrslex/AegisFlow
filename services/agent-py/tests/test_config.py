from app.config import DEFAULT_FX_RATES, Settings


def test_defaults_are_safe_and_match_compose():
    s = Settings(_env_file=None)
    assert s.agent_bypass_cache is True
    assert s.max_attempts == 3
    assert s.topic_requested == "tx.evaluation.requested"
    assert s.topic_completed == "tx.agent.completed"
    assert s.topic_dlq == "tx.evaluation.dlq"
    assert s.fx_rates_json == DEFAULT_FX_RATES


def test_env_overrides(monkeypatch):
    monkeypatch.setenv("LLM_PROVIDER", "gemini")
    monkeypatch.setenv("FX_RATES_JSON", '{"SGD": "0.75"}')
    monkeypatch.setenv("KAFKA_BROKERS", "a:9092, b:9092")
    s = Settings(_env_file=None)
    assert s.llm_provider == "gemini"
    assert str(s.fx_rates_json["SGD"]) == "0.75"
    assert s.kafka_bootstrap == ["a:9092", "b:9092"]
