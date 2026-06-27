"""Prometheus metrics for the validation/dedup layer.

the project's "monitoring first" rule asks for lag, throughput, and error rate
on every component. This is the component closest to the data quality
gate, so its metrics double as the quality signal Prometheus alerts on
(DLQ rate, completeness ratio) in addition to plain throughput.
"""

from prometheus_client import Counter, Gauge, Histogram, start_http_server

events_processed_total = Counter(
    "validator_events_processed_total",
    "Raw events read from the warehouse.inventory.delta topic",
)

events_validated_total = Counter(
    "validator_events_validated_total",
    "Events that passed schema + business-rule validation and were forwarded",
)

events_dlq_total = Counter(
    "validator_events_dlq_total",
    "Events routed to the dead-letter topic",
    ["reason"],
)

events_duplicate_total = Counter(
    "validator_events_duplicate_total",
    "Events dropped because their idempotency key was already seen",
)

batch_completeness_ratio = Gauge(
    "validator_batch_completeness_ratio",
    "Fraction of the most recent micro-batch that passed validation",
)

batch_processing_seconds = Histogram(
    "validator_batch_processing_seconds",
    "Time spent validating one micro-batch",
)


def start_metrics_server(port: int) -> None:
    start_http_server(port)
