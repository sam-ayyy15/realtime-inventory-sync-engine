"""Simulates warehouse inventory delta events and publishes them to Kafka.

Stands in for real warehouse management system (WMS) webhooks during local
development, so the rest of the pipeline can be built without a live WMS.
"""

import json
import os
import time
import uuid
from datetime import datetime, timezone

from dotenv import load_dotenv
from faker import Faker
from kafka import KafkaProducer

load_dotenv()

TOPIC = "warehouse.inventory.delta"
WAREHOUSE_IDS = [f"WH-{i:03d}" for i in range(1, 6)]
PRODUCT_IDS = [f"SKU-{i:05d}" for i in range(1, 201)]
EVENT_TYPES = ["restock", "sale", "adjustment", "return"]

fake = Faker()


def build_producer() -> KafkaProducer:
    broker = os.environ.get("KAFKA_BROKER", "localhost:9092")
    return KafkaProducer(
        bootstrap_servers=broker,
        # Pinned explicitly: kafka-python-ng's automatic broker API-version
        # probe (the default) intermittently times out against Redpanda
        # under load and raises NoBrokersAvailable even though the broker
        # is healthy and reachable - skipping that probe avoids it.
        api_version=(3, 4, 1),
        # Partitioning by warehouse_id keeps all events for one warehouse
        # in order on a single partition, which downstream stream joins
        # and per-warehouse windowed aggregates rely on.
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def build_event() -> dict:
    warehouse_id = fake.random_element(WAREHOUSE_IDS)
    event_type = fake.random_element(EVENT_TYPES)
    delta = fake.random_int(min=1, max=50)
    if event_type in ("sale",):
        delta = -delta

    event_time = datetime.now(timezone.utc).isoformat()
    return {
        "event_id": str(uuid.uuid4()),
        # Idempotency key lets downstream consumers dedupe Kafka retransmits
        # without re-deriving the event content.
        "idempotency_key": f"{warehouse_id}:{event_time}:{uuid.uuid4()}",
        "warehouse_id": warehouse_id,
        "product_id": fake.random_element(PRODUCT_IDS),
        "delta_quantity": delta,
        "event_type": event_type,
        "event_timestamp": event_time,
    }


def run(events_per_second: float = 5.0, max_events: int | None = None) -> None:
    producer = build_producer()
    delay = 1.0 / events_per_second
    sent = 0

    try:
        while max_events is None or sent < max_events:
            event = build_event()
            producer.send(TOPIC, key=event["warehouse_id"], value=event)
            sent += 1
            if sent % 50 == 0:
                producer.flush()
                print(f"sent {sent} events")
            time.sleep(delay)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
        print(f"stopped after {sent} events")


if __name__ == "__main__":
    run()
