"""Validator service: reads raw stock events and forwards clean, deduplicated ones.

For each micro-batch:
  1. Check each event against the Avro schema.
  2. Check business rules (event_rules.py).
  3. Drop duplicates using the idempotency key in Redis.
Rejected events go to the DLQ topic with a reason; the service never stops on bad input.
"""

import json
import os
from pathlib import Path

from dotenv import load_dotenv
from fastavro.validation import validate as avro_validate
from kafka import KafkaConsumer, KafkaProducer
from redis import Redis

from validation import event_rules
from validation.idempotency import IdempotencyChecker
from validation.schema_registry import SchemaRegistry
from validation import metrics

load_dotenv()

RAW_TOPIC = "warehouse.inventory.delta"
VALIDATED_TOPIC = "warehouse.inventory.delta.validated"
DLQ_TOPIC = "warehouse.inventory.delta.dlq"
SCHEMA_SUBJECT = "warehouse.inventory.delta-value"
SCHEMA_PATH = Path(__file__).parent.parent / "avro" / "schemas" / "warehouse_inventory_delta.avsc"

BATCH_SIZE = 25
BATCH_TIMEOUT_SECONDS = 5.0
METRICS_PORT = int(os.environ.get("VALIDATOR_METRICS_PORT", 8000))


def ensure_schema_registered(registry: SchemaRegistry) -> dict:
    """Registers the schema file as a new version if it has changed.

    Fails at startup if the change isn't backward compatible.
    """
    schema = json.loads(SCHEMA_PATH.read_text())
    if registry.get_latest_schema(SCHEMA_SUBJECT) != schema:
        schema_id = registry.register_schema(SCHEMA_SUBJECT, schema)
        print(f"registered schema version id={schema_id} for {SCHEMA_SUBJECT}", flush=True)
    return schema


def run() -> None:
    metrics.start_metrics_server(METRICS_PORT)
    broker = os.environ.get("KAFKA_BROKER", "localhost:9092")
    redis_client = Redis(
        host=os.environ.get("REDIS_HOST", "localhost"),
        port=int(os.environ.get("REDIS_PORT", 6379)),
    )

    registry = SchemaRegistry(redis_client)
    schema = ensure_schema_registered(registry)
    idempotency = IdempotencyChecker(redis_client)
    rules = event_rules.load_rules()

    # api_version is pinned because the client's version probe is unreliable
    # against Redpanda. Messages are decoded in the loop rather than by a
    # value_deserializer, so invalid JSON can go to the DLQ instead of
    # crashing the consumer on the same message after every restart.
    consumer = KafkaConsumer(
        RAW_TOPIC,
        bootstrap_servers=broker,
        api_version=(3, 4, 1),
        # A group_id is needed for offsets to be committed across restarts.
        group_id="inventory-validator",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=int(BATCH_TIMEOUT_SECONDS * 1000),
    )
    producer = KafkaProducer(
        bootstrap_servers=broker,
        api_version=(3, 4, 1),
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"validator listening on {RAW_TOPIC}, schema subject {SCHEMA_SUBJECT}", flush=True)
    batch: list[dict] = []
    keys: list[str] = []

    def flush() -> None:
        if not batch:
            return
        _process_batch(batch, keys, schema, rules, idempotency, producer)
        batch.clear()
        keys.clear()

    while True:
        for message in consumer:
            key = _safe_decode_key(message.key)
            event = _safe_decode_json(message.value)
            if event is None:
                _send_to_dlq(
                    producer,
                    key or "",
                    {"raw_bytes_preview": message.value[:200].decode("utf-8", errors="replace")},
                    "invalid_json",
                )
                continue

            batch.append(event)
            keys.append(key or event.get("warehouse_id", ""))
            if len(batch) >= BATCH_SIZE:
                flush()
        flush()  # consumer_timeout_ms elapsed with no new messages


def _safe_decode_key(raw_key: bytes | None) -> str | None:
    if raw_key is None:
        return None
    try:
        return raw_key.decode("utf-8")
    except UnicodeDecodeError:
        return None


def _safe_decode_json(raw_value: bytes) -> dict | None:
    try:
        decoded = json.loads(raw_value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    return decoded if isinstance(decoded, dict) else None


def _process_batch(
    batch: list[dict],
    keys: list[str],
    schema: dict,
    rules: dict,
    idempotency: IdempotencyChecker,
    producer: KafkaProducer,
) -> None:
    """Runs the schema check, business rules and dedup for one micro-batch.

    Dedup runs last so Redis is only called for events that will be forwarded.
    """
    metrics.events_processed_total.inc(len(batch))
    with metrics.batch_processing_seconds.time():
        key_by_event: dict[int, str] = {}
        schema_ok_events = []
        for event, key in zip(batch, keys):
            if avro_validate(event, schema, raise_errors=False):
                schema_ok_events.append(event)
                key_by_event[id(event)] = key
            else:
                _send_to_dlq(producer, key, event, "schema_validation_failed")

        if schema_ok_events:
            result = event_rules.validate_batch(schema_ok_events, rules)
            for event, reason in result.invalid_events:
                _send_to_dlq(producer, key_by_event[id(event)], event, reason)

            metrics.batch_completeness_ratio.set(result.completeness_ratio)
            if not result.meets_completeness_gate:
                print(
                    f"WARNING: batch completeness {result.completeness_ratio:.2%} "
                    f"below {rules['min_completeness_ratio']:.0%} gate",
                    flush=True,
                )

            for event in result.valid_events:
                if idempotency.is_new(event["idempotency_key"]):
                    producer.send(VALIDATED_TOPIC, key=key_by_event[id(event)], value=event)
                    metrics.events_validated_total.inc()
                else:
                    metrics.events_duplicate_total.inc()

        producer.flush()


def _send_to_dlq(producer: KafkaProducer, key: str, event: dict, reason: str) -> None:
    producer.send(DLQ_TOPIC, key=key, value={"reason": reason, "event": event})
    metrics.events_dlq_total.labels(reason=reason).inc()


if __name__ == "__main__":
    run()
