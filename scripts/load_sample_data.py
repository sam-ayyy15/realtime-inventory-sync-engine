"""Loads sample_data/*.jsonl into Kafka, for a one-shot, reproducible demo
of the full pipeline (as opposed to producers/, which generate an
unbounded random stream forever).

Every timestamp in the dataset is shifted by the same constant offset so
the most recent event becomes "now" - this keeps the data outside
validation's max_future_skew_minutes bound and inside Spark's watermark
lateness regardless of how long ago scripts/generate_sample_data.py was
run. Relative spacing between events (and thus window-aggregate/
fulfillment-join behavior) is preserved exactly.

Every event_id/order_id and idempotency_key is also re-randomized on each
run (the sample_data/ files themselves are static and reused as-is).
This matters specifically because order.placed has no idempotency check
anywhere in the pipeline (see docs/ARCHITECTURE.md) - replaying the same
static order_id twice would resend 150 "new" orders on the second run
while their already-delivered fulfillment deltas get silently deduped
away by the validator's Redis idempotency check, making every one of
them look unfulfilled. Fresh IDs each run make every load behave like a
real, independent batch of traffic, safe to repeat.

Usage (host venv, Redpanda already up via docker compose):
    python scripts/load_sample_data.py
"""

import argparse
import json
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from kafka import KafkaProducer

DATA_DIR = Path(__file__).parent.parent / "sample_data"
DELTA_TOPIC = "warehouse.inventory.delta"
ORDER_TOPIC = "order.placed"


def load_jsonl(path: Path) -> list[dict]:
    with path.open() as f:
        return [json.loads(line) for line in f if line.strip()]


def build_producer(broker: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=broker,
        # Pinned for the same reason as producers/: kafka-python-ng's
        # automatic broker API-version probe is flaky against Redpanda.
        api_version=(3, 4, 1),
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default="localhost:19092", help="Kafka/Redpanda bootstrap server")
    parser.add_argument(
        "--events-per-second",
        type=float,
        default=20.0,
        help="Replay throttle. Use a high value (or 0 to disable throttling) for an instant bulk load.",
    )
    args = parser.parse_args()

    deltas = load_jsonl(DATA_DIR / "warehouse_inventory_delta.jsonl")
    orders = load_jsonl(DATA_DIR / "order_placed.jsonl")

    timeline = [(d["event_timestamp"], DELTA_TOPIC, d["warehouse_id"], d, "event_timestamp") for d in deltas]
    timeline += [(o["order_timestamp"], ORDER_TOPIC, o["warehouse_id"], o, "order_timestamp") for o in orders]
    timeline.sort(key=lambda row: row[0])

    latest_ts = datetime.fromisoformat(timeline[-1][0])
    shift = datetime.now(latest_ts.tzinfo) - latest_ts

    producer = build_producer(args.broker)
    delay = 1.0 / args.events_per_second if args.events_per_second > 0 else 0.0

    run_nonce = uuid.uuid4().hex[:8]

    sent_deltas = sent_orders = 0
    for _, topic, key, record, ts_field in timeline:
        shifted = record.copy()
        shifted[ts_field] = (datetime.fromisoformat(record[ts_field]) + shift).isoformat()
        shifted["idempotency_key"] = f"{shifted['idempotency_key']}:{run_nonce}"
        # order_id is tagged (not replaced) on both the order and its
        # fulfilment delta, so the Spark join can still pair them up.
        if record.get("order_id"):
            shifted["order_id"] = f"{record['order_id']}:{run_nonce}"
        if topic == DELTA_TOPIC:
            shifted["event_id"] = str(uuid.uuid4())
            sent_deltas += 1
        else:
            sent_orders += 1
        producer.send(topic, key=key, value=shifted)
        if delay:
            time.sleep(delay)

    # Spark's stream-stream join only emits a pending order as
    # "unfulfilled" once its watermark proves no late match is still
    # possible (see docs/ARCHITECTURE.md / TROUBLESHOOTING.md's watermark
    # notes) - which requires *later* events to actually arrive and push
    # the watermark forward. Without this, orders near the end of the
    # batch whose 2-minute grace window extends past the last real event
    # would sit in pending state forever. A couple of harmless advancer
    # events a few minutes past the last real timestamp resolves all of
    # them deterministically.
    advance_to = datetime.fromisoformat(timeline[-1][0]) + shift + timedelta(minutes=4)
    producer.send(
        DELTA_TOPIC,
        key="WH-001",
        value={
            "event_id": str(uuid.uuid4()),
            "idempotency_key": f"WH-001:SAMPLE-WATERMARK-ADVANCER:{uuid.uuid4()}",
            "warehouse_id": "WH-001",
            "product_id": "SKU-00001",
            "delta_quantity": 1,
            "event_type": "restock",
            "event_timestamp": advance_to.isoformat(),
            "source_system": "sample-data-generator",
        },
    )
    producer.send(
        ORDER_TOPIC,
        key="WH-001",
        value={
            "order_id": f"SAMPLE-WATERMARK-ADVANCER:{run_nonce}",
            "idempotency_key": f"order:WH-001:SAMPLE-WATERMARK-ADVANCER:{uuid.uuid4()}",
            "warehouse_id": "WH-001",
            "product_id": "SKU-00001",
            "quantity": 1,
            "customer_id": "sample-watermark-advancer",
            "order_timestamp": advance_to.isoformat(),
        },
    )

    producer.flush()
    producer.close()
    print(f"sent {sent_deltas} warehouse delta events to {DELTA_TOPIC}")
    print(f"sent {sent_orders} orders to {ORDER_TOPIC}")
    print("timestamps shifted so the latest event lands at ~now; relative spacing preserved")
    print("sent 2 trailing watermark-advancer events so all pending join state flushes")


if __name__ == "__main__":
    main()
