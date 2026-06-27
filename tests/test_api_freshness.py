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
    """Regression test: an empty inventory_events table used to produce
    float('inf'), which Python's JSON encoder can't serialize, turning a
    503 into an unhandled 500. None must raise a clean 503 instead.
    """
    with pytest.raises(HTTPException) as exc_info:
        _enforce_freshness_gate(None)
    assert exc_info.value.status_code == 503
    assert "no rows at all" in exc_info.value.detail


@pytest.mark.parametrize("limit", [-1, 0])
def test_reorder_recommendations_rejects_non_positive_limit(limit):
    """Regression test: recommendations[:limit] applies Python slice
    semantics, so an unvalidated negative limit (e.g. -1) used to silently
    return "all but the last N" results instead of erroring - found via
    adversarial testing (docs/TROUBLESHOOTING.md, scenario 5). Rejected by
    FastAPI's query validation before the route body (and the DB pool) is
    ever touched, so no live Postgres is needed here.
    """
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
    """Regression test: a NUL byte in a path param used to reach psycopg2
    unfiltered and raise an unhandled ValueError ("A string literal cannot
    contain NUL (0x00) characters"), turning into a bare 500 - found via
    adversarial testing (docs/TROUBLESHOOTING.md, scenario 6). Quotes and
    other SQL metacharacters were never actually exploitable (psycopg2
    parameterizes every query), but they're still outside the WH-001 /
    SKU-00001 ID format every producer emits, so the route now rejects
    them with a clean 422 rather than depending on the DB layer to behave.
    """
    client = TestClient(app)
    encoded = urllib.parse.quote(product_id, safe="")
    response = client.get(f"/inventory/WH-001/{encoded}")
    assert response.status_code == 422
