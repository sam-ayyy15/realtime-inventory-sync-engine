"""Validation & Dedup layer: raw events in, clean deduped events out.

Consumes the raw `warehouse.inventory.delta` topic and, for each micro-batch:
  1. checks each event's shape against the registered Avro schema
  2. runs the surviving events through Great Expectations business rules
  3. checks each surviving event's idempotency key against Redis
Malformed/rule-failing events go to the DLQ topic with a reason instead of
crashing the service, per the "stream jobs must handle malformed events
gracefully" rule in the project guidelines.
"""

import json
import os
from pathlib import Path

from dotenv import load_dotenv
from fastavro.validation import validate as avro_validate
from kafka import KafkaConsumer, KafkaProducer
from redis import Redis

from validation.expectations import InventoryEventValidator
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
    """Registers the on-disk schema as the subject's latest version if it
    changed. register_schema() enforces backward compatibility, so a
    breaking edit to the .avsc file stops the validator at startup instead
    of silently letting old and new producers disagree mid-stream.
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
    ge_validator = InventoryEventValidator()

    # api_version pinned explicitly on both clients: kafka-python-ng's
    # automatic broker API-version probe intermittently times out against
    # Redpanda under load and raises NoBrokersAvailable even though the
    # broker is healthy and reachable.
    #
    # No value_deserializer/key_deserializer here deliberately: a
    # JSONDecodeError raised inside kafka-python's own deserializer
    # callback happens deep in its internal fetch/iterator machinery,
    # before a message ever reaches the loop body below - no try/except
    # around the loop can catch it, the consumer just crashes. Worse, the
    # offset for that message is never marked consumed, so on restart the
    # consumer hits the exact same poison-pill message and crashes again,
    # forever. Decoding manually in the loop, where a failure can be
    # caught and routed to the DLQ instead, avoids both problems.
    consumer = KafkaConsumer(
        RAW_TOPIC,
        bootstrap_servers=broker,
        api_version=(3, 4, 1),
        # Without an explicit group_id, kafka-python disables consumer-
        # group coordination entirely: no offsets are ever committed, so
        # every restart replays the *entire* topic from "earliest" again
        # instead of resuming where it left off.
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
        _process_batch(batch, keys, schema, ge_validator, idempotency, producer)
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
    ge_validator: InventoryEventValidator,
    idempotency: IdempotencyChecker,
    producer: KafkaProducer,
) -> None:
    metrics.events_processed_total.inc(len(batch))
    with metrics.batch_processing_seconds.time():
        schema_ok_events = []
        for event, key in zip(batch, keys):
            if avro_validate(event, schema, raise_errors=False):
                schema_ok_events.append((event, key))
            else:
                _send_to_dlq(producer, key, event, "schema_validation_failed")

        if not schema_ok_events:
            return

        result = ge_validator.validate_batch([e for e, _ in schema_ok_events])
        for event, reason in result.invalid_events:
            matching_key = next(k for e, k in schema_ok_events if e is event)
            _send_to_dlq(producer, matching_key, event, reason)

        metrics.batch_completeness_ratio.set(result.completeness_ratio)
        if not result.meets_completeness_gate:
            print(
                f"WARNING: batch completeness {result.completeness_ratio:.2%} "
                f"below {ge_validator.rules['min_completeness_ratio']:.0%} gate"
            )

        for event in result.valid_events:
            matching_key = next(k for e, k in schema_ok_events if e is event)
            if idempotency.is_new(event["idempotency_key"]):
                producer.send(VALIDATED_TOPIC, key=matching_key, value=event)
                metrics.events_validated_total.inc()
            else:
                metrics.events_duplicate_total.inc()

        producer.flush()


def _send_to_dlq(producer: KafkaProducer, key: str, event: dict, reason: str) -> None:
    producer.send(DLQ_TOPIC, key=key, value={"reason": reason, "event": event})
    metrics.events_dlq_total.labels(reason=reason).inc()


if __name__ == "__main__":
    run()
