import json
from pathlib import Path

import fakeredis
import pytest

SCHEMA_PATH = (
    Path(__file__).parent.parent / "avro" / "schemas" / "warehouse_inventory_delta.avsc"
)


@pytest.fixture
def redis_client():
    return fakeredis.FakeRedis()


@pytest.fixture
def inventory_delta_schema() -> dict:
    return json.loads(SCHEMA_PATH.read_text())


@pytest.fixture
def valid_event() -> dict:
    return {
        "event_id": "evt-1",
        "idempotency_key": "WH-001:2026-01-01T00:00:00Z:abc",
        "warehouse_id": "WH-001",
        "product_id": "SKU-00001",
        "delta_quantity": 5,
        "event_type": "restock",
        "event_timestamp": "2026-01-01T00:00:00Z",
    }
