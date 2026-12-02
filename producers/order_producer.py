"""Simulates customer orders and, most of the time, the resulting warehouse
fulfillment event.

In a real system, placing an order eventually triggers the warehouse
management system to decrement stock and emit an inventory delta - but that
second step can fail to happen (a sync bug, a dropped webhook). We don't
have a real WMS reacting to orders, so this producer plays both roles: for
~15% of orders it deliberately skips the fulfillment event, simulating that
failure. That gap is exactly what the Spark job's order/inventory stream
join in Phase 3 is built to catch.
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

ORDER_TOPIC = "order.placed"
INVENTORY_TOPIC = "warehouse.inventory.delta"
WAREHOUSE_IDS = [f"WH-{i:03d}" for i in range(1, 6)]
PRODUCT_IDS = [f"SKU-{i:05d}" for i in range(1, 201)]
FULFILLMENT_SUCCESS_RATE = 0.85

fake = Faker()


def build_producer() -> KafkaProducer:
    broker = os.environ.get("KAFKA_BROKER", "localhost:19092")
    return KafkaProducer(
        bootstrap_servers=broker,
        # Pinned explicitly: kafka-python-ng's automatic broker API-version
        # probe intermittently times out against Redpanda under load and
        # raises NoBrokersAvailable even though the broker is healthy.
        api_version=(3, 4, 1),
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def build_order(warehouse_id: str, product_id: str, quantity: int, order_time: str) -> dict:
    return {
        "order_id": str(uuid.uuid4()),
        "idempotency_key": f"order:{warehouse_id}:{order_time}:{uuid.uuid4()}",
        "warehouse_id": warehouse_id,
        "product_id": product_id,
        "quantity": quantity,
        "customer_id": fake.uuid4(),
        "order_timestamp": order_time,
    }


def build_fulfillment_delta(
    order_id: str, warehouse_id: str, product_id: str, quantity: int, event_time: str
) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "idempotency_key": f"{warehouse_id}:{event_time}:{uuid.uuid4()}",
        "warehouse_id": warehouse_id,
        "product_id": product_id,
        "delta_quantity": -quantity,
        "event_type": "sale",
        "event_timestamp": event_time,
        # Links the fulfillment to its order for the Spark stream join.
        "order_id": order_id,
    }


def run(orders_per_second: float = 3.0, max_orders: int | None = None) -> None:
    producer = build_producer()
    delay = 1.0 / orders_per_second
    sent = 0
    skipped_fulfillment = 0

    try:
        while max_orders is None or sent < max_orders:
            warehouse_id = fake.random_element(WAREHOUSE_IDS)
            product_id = fake.random_element(PRODUCT_IDS)
            quantity = fake.random_int(min=1, max=10)
            order_time = datetime.now(timezone.utc).isoformat()

            order = build_order(warehouse_id, product_id, quantity, order_time)
            producer.send(ORDER_TOPIC, key=warehouse_id, value=order)

            if fake.random.random() < FULFILLMENT_SUCCESS_RATE:
                delta = build_fulfillment_delta(order["order_id"], warehouse_id, product_id, quantity, order_time)
                producer.send(INVENTORY_TOPIC, key=warehouse_id, value=delta)
            else:
                skipped_fulfillment += 1

            sent += 1
            if sent % 50 == 0:
                producer.flush()
                print(f"sent {sent} orders ({skipped_fulfillment} unfulfilled)")
            time.sleep(delay)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
        print(f"stopped after {sent} orders ({skipped_fulfillment} unfulfilled)")


if __name__ == "__main__":
    run()
