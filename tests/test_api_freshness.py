import urllib.parse

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from api.app import _enforce_freshness_gate, app


def test_freshness_gate_passes_when_fresh():
    _enforce_freshness_gate(5.0)  # should not raise


def test_freshness_gate_rejects_stale_data():
    with pytest.raises(HTTPException) as exc_info:
        _enforce_freshness_gate(300.0)
    assert exc_info.value.status_code == 503


def test_freshness_gate_rejects_no_data_without_crashing():
    """An empty table must give a 503, not a 500."""
    with pytest.raises(HTTPException) as exc_info:
        _enforce_freshness_gate(None)
    assert exc_info.value.status_code == 503
    assert "no rows at all" in exc_info.value.detail


@pytest.mark.parametrize("limit", [-1, 0])
def test_reorder_recommendations_rejects_non_positive_limit(limit):
    """Rejected by query validation, so no database is needed."""
    client = TestClient(app)
    response = client.get("/reorder-recommendations", params={"limit": limit})
    assert response.status_code == 422


@pytest.mark.parametrize(
    "product_id",
    [
        "SKU\x00NULLBYTE",
        "SKU-00001' OR '1'='1",
        "SKU-00001'; DROP TABLE inventory_current; --",
        "O'Brien",
    ],
)
def test_inventory_lookup_rejects_ids_outside_known_format(product_id):
    """Invalid ids get a 422 before reaching the database."""
    client = TestClient(app)
    encoded = urllib.parse.quote(product_id, safe="")
    response = client.get(f"/inventory/WH-001/{encoded}")
    assert response.status_code == 422
