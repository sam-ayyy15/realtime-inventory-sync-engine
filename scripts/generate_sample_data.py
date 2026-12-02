"""Generates a deterministic, schema-valid synthetic dataset and writes it
to sample_data/ as JSON Lines - one warehouse delta event or order per line.

This is a fixed, finite dataset (unlike producers/, which generate an
unbounded random stream) for new contributors to load once and see a
complete, predictable demo: a known number of orders, a known fraction
left deliberately unfulfilled, and one deliberate volume spike. See
HOW_TO_RUN.md for how to load it and what to expect afterward.

Re-run this script any time to regenerate sample_data/ from scratch - the
fixed random seed makes it byte-for-byte reproducible.
"""

import json
import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

SEED = 20260101
OUTPUT_DIR = Path(__file__).parent.parent / "sample_data"

WAREHOUSE_IDS = [f"WH-{i:03d}" for i in range(1, 6)]
PRODUCT_IDS = [f"SKU-{i:05d}" for i in range(1, 201)]

# Matches validation/validation_rules.yml: allowed_event_types and the
# delta_quantity bounds ([-1000, 1000], nonzero).
BACKGROUND_EVENT_TYPES = ["restock", "sale", "adjustment", "return"]

NUM_ORDERS = 150
ORDER_FULFILLMENT_RATE = 0.85  # matches producers/order_producer.py
NUM_BACKGROUND_EVENTS = 400

# One deliberate, easy-to-find anomaly: a burst of "sale" events for a
# single warehouse/product, comfortably over both NET_DELTA_THRESHOLD=200
# and EVENT_COUNT_THRESHOLD=30 in spark/anomaly_detection.py, so the
# windowed anomaly-detection path has something concrete to flag.
SPIKE_WAREHOUSE = "WH-002"
SPIKE_PRODUCT = "SKU-00099"
SPIKE_EVENT_COUNT = 40
SPIKE_QUANTITY_EACH = 8  # 40 * 8 = 320 net_delta, over the 200 threshold


def iso(dt: datetime) -> str:
    return dt.isoformat()


def main() -> None:
    rng = random.Random(SEED)
    OUTPUT_DIR.mkdir(exist_ok=True)

    # All timestamps are generated relative to this anchor; scripts/load_sample_data.py
    # shifts every timestamp by a constant offset at load time so the data
    # always looks "freshly happening" regardless of when it's loaded.
    base_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
    cursor = base_time

    delta_events = []
    order_events = []

    def next_tick(min_s: float, max_s: float) -> datetime:
        nonlocal cursor
        cursor = cursor + timedelta(seconds=rng.uniform(min_s, max_s))
        return cursor

    # --- Orders, each optionally followed by its matching fulfillment delta ---
    unfulfilled_count = 0
    for i in range(NUM_ORDERS):
        order_id = str(uuid.uuid4())
        warehouse_id = rng.choice(WAREHOUSE_IDS)
        product_id = rng.choice(PRODUCT_IDS)
        quantity = rng.randint(1, 10)
        order_time = next_tick(0.5, 4.0)

        order_events.append(
            {
                "order_id": order_id,
                "idempotency_key": f"order:{warehouse_id}:SAMPLE:{i:06d}",
                "warehouse_id": warehouse_id,
                "product_id": product_id,
                "quantity": quantity,
                "customer_id": f"sample-customer-{i:06d}",
                "order_timestamp": iso(order_time),
            }
        )

        if rng.random() < ORDER_FULFILLMENT_RATE:
            # Fulfilled well within the 2-minute join grace
            # (JOIN_FULFILLMENT_GRACE in spark/inventory_pipeline.py).
            fulfillment_time = order_time + timedelta(seconds=rng.uniform(5, 60))
            delta_events.append(
                {
                    "event_id": str(uuid.uuid4()),
                    "idempotency_key": f"{warehouse_id}:SAMPLE-FULFILL:{i:06d}",
                    "warehouse_id": warehouse_id,
                    "product_id": product_id,
                    "delta_quantity": -quantity,
                    "event_type": "sale",
                    "event_timestamp": iso(fulfillment_time),
                    "source_system": "sample-data-generator",
                    "order_id": order_id,
                }
            )
        else:
            unfulfilled_count += 1

    # --- Background warehouse activity, unrelated to any order ---
    for i in range(NUM_BACKGROUND_EVENTS):
        warehouse_id = rng.choice(WAREHOUSE_IDS)
        event_type = rng.choice(BACKGROUND_EVENT_TYPES)
        quantity = rng.randint(1, 50)
        if event_type == "sale":
            quantity = -quantity
        event_time = next_tick(0.2, 2.0)

        delta_events.append(
            {
                "event_id": str(uuid.uuid4()),
                "idempotency_key": f"{warehouse_id}:SAMPLE-BG:{i:06d}",
                "warehouse_id": warehouse_id,
                "product_id": rng.choice(PRODUCT_IDS),
                "delta_quantity": quantity,
                "event_type": event_type,
                "event_timestamp": iso(event_time),
                "source_system": "sample-data-generator",
            }
        )

    # --- Deliberate volume-spike burst ---
    spike_start = next_tick(1.0, 3.0)
    for i in range(SPIKE_EVENT_COUNT):
        event_time = spike_start + timedelta(seconds=rng.uniform(0, 20))
        delta_events.append(
            {
                "event_id": str(uuid.uuid4()),
                "idempotency_key": f"{SPIKE_WAREHOUSE}:SAMPLE-SPIKE:{i:06d}",
                "warehouse_id": SPIKE_WAREHOUSE,
                "product_id": SPIKE_PRODUCT,
                "delta_quantity": -SPIKE_QUANTITY_EACH,
                "event_type": "sale",
                "event_timestamp": iso(event_time),
                "source_system": "sample-data-generator",
            }
        )
    cursor = spike_start + timedelta(seconds=20)

    delta_events.sort(key=lambda e: e["event_timestamp"])
    order_events.sort(key=lambda e: e["order_timestamp"])

    delta_path = OUTPUT_DIR / "warehouse_inventory_delta.jsonl"
    order_path = OUTPUT_DIR / "order_placed.jsonl"

    with delta_path.open("w") as f:
        for event in delta_events:
            f.write(json.dumps(event) + "\n")

    with order_path.open("w") as f:
        for order in order_events:
            f.write(json.dumps(order) + "\n")

    print(f"wrote {len(delta_events)} warehouse delta events -> {delta_path}")
    print(f"wrote {len(order_events)} orders -> {order_path}")
    print(f"  of which {unfulfilled_count} ({unfulfilled_count / NUM_ORDERS:.0%}) have no fulfillment event")
    print(f"  deliberate volume spike: {SPIKE_EVENT_COUNT} sale events on {SPIKE_WAREHOUSE}/{SPIKE_PRODUCT}")
    print(f"  time span: {base_time.isoformat()} -> {cursor.isoformat()}")


if __name__ == "__main__":
    main()
