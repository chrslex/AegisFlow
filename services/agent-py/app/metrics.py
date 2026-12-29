from prometheus_client import Counter, Gauge, Histogram

EVENTS_CONSUMED = Counter("agent_events_consumed_total", "Kafka messages consumed from tx.evaluation.requested")
EVALUATIONS = Counter("agent_evaluations_total", "Evaluations by final outcome", ["outcome"])
EVALUATION_DURATION = Histogram(
    "agent_evaluation_duration_seconds",
    "End-to-end time to evaluate one transaction (including retries)",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
)
TOOL_DURATION = Histogram(
    "agent_tool_duration_seconds",
    "Duration of each agent step",
    ["tool"],
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
)
RETRIES = Counter("agent_retries_total", "Evaluation attempts that failed and were retried")
DLQ_PUBLISHED = Counter("agent_dlq_published_total", "Messages routed to the DLQ", ["error_type"])
LLM_CACHE_HITS = Counter("agent_llm_cache_hits_total", "Gateway responses served from the semantic cache")
IN_FLIGHT = Gauge("agent_evaluations_in_flight", "Evaluations currently running")
