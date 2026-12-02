"""Serving layer: REST APIs for inventory availability, stockout
prediction, and reorder recommendations.

Per the project's data-quality-gate rule, no response is served from stale
data: every endpoint checks pipeline-wide freshness (max(ingested_at)
across inventory_events) before answering, and returns 503 rather than a
silently-stale number if the pipeline hasn't written anything in over
FRESHNESS_THRESHOLD_SECONDS. This is the same signal Prometheus alerts on
(monitoring/alert_rules.yml's PipelineFreshnessStale) - here it gates the
API directly instead of just paging someone.
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException, Path, Query
from prometheus_fastapi_instrumentator import Instrumentator
from pydantic import BaseModel

from api import db, rules

FRESHNESS_THRESHOLD_SECONDS = int(os.environ.get("FRESHNESS_THRESHOLD_SECONDS", 120))
STOCKOUT_LOOKBACK_DAYS = int(os.environ.get("STOCKOUT_LOOKBACK_DAYS", 7))

# Matches the WH-001 / SKU-00001 style IDs produced everywhere upstream
# (see producers/). Rejecting anything else at the routing layer - rather
# than passing it through to psycopg2 - is what turns a NUL byte or other
# control character in a path segment into a clean 422 instead of an
# unhandled ValueError (psycopg2 refuses NUL bytes in query parameters).
ID_PATTERN = r"^[A-Za-z0-9_-]+$"


@asynccontextmanager
async def lifespan(_app: FastAPI):
    db.init_pool()
    yield
    db.close_pool()


app = FastAPI(title="Inventory Sync Pipeline - Serving API", lifespan=lifespan)
Instrumentator().instrument(app).expose(app)


class AvailabilityResponse(BaseModel):
    warehouse_id: str
    product_id: str
    quantity_on_hand: int
    last_updated: str
    pipeline_freshness_seconds: Optional[float]


class AggregateAvailabilityResponse(BaseModel):
    product_id: str
    total_quantity_on_hand: int
    by_warehouse: list[dict]
    pipeline_freshness_seconds: Optional[float]


class StockoutPredictionResponse(BaseModel):
    warehouse_id: str
    product_id: str
    quantity_on_hand: int
    avg_daily_consumption: float
    days_until_stockout: Optional[float]
    risk_level: str
    demand_source: str


class ReorderRecommendation(BaseModel):
    warehouse_id: str
    product_id: str
    quantity_on_hand: int
    avg_daily_consumption: float
    days_until_stockout: Optional[float]
    recommended_reorder_quantity: int
    demand_source: str


class QualityStatusResponse(BaseModel):
    pipeline_freshness_seconds: Optional[float]
    is_fresh: bool
    anomalies_last_10min: int


def _pipeline_freshness_seconds(cur) -> Optional[float]:
    """None means "no rows at all" (e.g. just after a full tiering run) -
    a distinct, more accurate state than "infinitely stale," and one that
    doesn't break JSON serialization the way float('inf') does.
    """
    cur.execute("SELECT extract(epoch FROM now() - max(ingested_at)) AS seconds FROM inventory_events")
    row = cur.fetchone()
    seconds = row["seconds"] if row else None
    return float(seconds) if seconds is not None else None


def _enforce_freshness_gate(freshness_seconds: Optional[float]) -> None:
    if freshness_seconds is None or freshness_seconds > FRESHNESS_THRESHOLD_SECONDS:
        detail = (
            "Data quality gate failed: inventory_events has no rows at all."
            if freshness_seconds is None
            else (
                f"Data quality gate failed: pipeline freshness "
                f"{freshness_seconds:.0f}s exceeds the {FRESHNESS_THRESHOLD_SECONDS}s "
                "threshold. No new validated events have reached the hot tier recently."
            )
        )
        raise HTTPException(status_code=503, detail=detail)


def _consumption_for(cur, warehouse_id: str, product_id: str) -> tuple[int, float, str]:
    cur.execute(
        """
        SELECT quantity_on_hand FROM inventory_current
        WHERE warehouse_id = %s AND product_id = %s
        """,
        (warehouse_id, product_id),
    )
    current = cur.fetchone()
    if current is None:
        raise HTTPException(status_code=404, detail="No inventory record for this warehouse/product")

    cur.execute(
        """
        SELECT COALESCE(SUM(-delta_quantity), 0) AS total_sold
        FROM inventory_events
        WHERE warehouse_id = %s AND product_id = %s
          AND event_type = 'sale'
          AND event_timestamp > now() - INTERVAL '%s days'
        """,
        (warehouse_id, product_id, STOCKOUT_LOOKBACK_DAYS),
    )
    total_sold = float(cur.fetchone()["total_sold"])

    cur.execute(
        """
        SELECT avg_daily_demand FROM demand_baseline
        WHERE warehouse_id = %s AND product_id = %s
        """,
        (warehouse_id, product_id),
    )
    baseline = cur.fetchone()
    daily_consumption, demand_source = rules.effective_daily_demand(
        float(baseline["avg_daily_demand"]) if baseline else None, total_sold, STOCKOUT_LOOKBACK_DAYS
    )
    return current["quantity_on_hand"], daily_consumption, demand_source


@app.get("/health")
def health():
    with db.get_cursor() as cur:
        cur.execute("SELECT 1")
    return {"status": "ok"}


@app.get("/quality/status", response_model=QualityStatusResponse)
def quality_status():
    with db.get_cursor() as cur:
        freshness = _pipeline_freshness_seconds(cur)
        cur.execute(
            "SELECT count(*) AS c FROM inventory_anomalies WHERE detected_at > now() - interval '10 minutes'"
        )
        anomalies = cur.fetchone()["c"]
    return QualityStatusResponse(
        pipeline_freshness_seconds=freshness,
        is_fresh=freshness is not None and freshness <= FRESHNESS_THRESHOLD_SECONDS,
        anomalies_last_10min=anomalies,
    )


@app.get("/inventory/{warehouse_id}/{product_id}", response_model=AvailabilityResponse)
def get_warehouse_availability(
    warehouse_id: str = Path(pattern=ID_PATTERN),
    product_id: str = Path(pattern=ID_PATTERN),
):
    with db.get_cursor() as cur:
        freshness = _pipeline_freshness_seconds(cur)
        _enforce_freshness_gate(freshness)

        cur.execute(
            """
            SELECT quantity_on_hand, last_updated FROM inventory_current
            WHERE warehouse_id = %s AND product_id = %s
            """,
            (warehouse_id, product_id),
        )
        row = cur.fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="No inventory record for this warehouse/product")

    return AvailabilityResponse(
        warehouse_id=warehouse_id,
        product_id=product_id,
        quantity_on_hand=row["quantity_on_hand"],
        last_updated=row["last_updated"].isoformat(),
        pipeline_freshness_seconds=freshness,
    )


@app.get("/inventory/{product_id}", response_model=AggregateAvailabilityResponse)
def get_aggregate_availability(product_id: str = Path(pattern=ID_PATTERN)):
    with db.get_cursor() as cur:
        freshness = _pipeline_freshness_seconds(cur)
        _enforce_freshness_gate(freshness)

        cur.execute(
            """
            SELECT warehouse_id, quantity_on_hand FROM inventory_current
            WHERE product_id = %s
            """,
            (product_id,),
        )
        rows = cur.fetchall()

    if not rows:
        raise HTTPException(status_code=404, detail="No inventory record for this product")

    return AggregateAvailabilityResponse(
        product_id=product_id,
        total_quantity_on_hand=sum(r["quantity_on_hand"] for r in rows),
        by_warehouse=[dict(r) for r in rows],
        pipeline_freshness_seconds=freshness,
    )


@app.get("/stockout-prediction/{warehouse_id}/{product_id}", response_model=StockoutPredictionResponse)
def get_stockout_prediction(
    warehouse_id: str = Path(pattern=ID_PATTERN),
    product_id: str = Path(pattern=ID_PATTERN),
):
    with db.get_cursor() as cur:
        freshness = _pipeline_freshness_seconds(cur)
        _enforce_freshness_gate(freshness)
        quantity_on_hand, daily_consumption, demand_source = _consumption_for(cur, warehouse_id, product_id)

    days_remaining = rules.days_until_stockout(quantity_on_hand, daily_consumption)
    return StockoutPredictionResponse(
        warehouse_id=warehouse_id,
        product_id=product_id,
        quantity_on_hand=quantity_on_hand,
        avg_daily_consumption=round(daily_consumption, 2),
        days_until_stockout=round(days_remaining, 1) if days_remaining is not None else None,
        risk_level=rules.stockout_risk_level(days_remaining),
        demand_source=demand_source,
    )


@app.get("/reorder-recommendations", response_model=list[ReorderRecommendation])
def get_reorder_recommendations(limit: int = Query(50, ge=1)):
    # ge=1 because recommendations[:limit] applies Python slice semantics:
    # an unvalidated negative limit (e.g. -1) silently returns "all but the
    # last N" instead of an empty result or a 422 - found via adversarial
    # testing (docs/TROUBLESHOOTING.md, scenario 5).
    with db.get_cursor() as cur:
        freshness = _pipeline_freshness_seconds(cur)
        _enforce_freshness_gate(freshness)

        cur.execute(
            """
            SELECT
                c.warehouse_id,
                c.product_id,
                c.quantity_on_hand,
                COALESCE(s.total_sold, 0) AS total_sold,
                b.avg_daily_demand AS baseline_daily_demand
            FROM inventory_current c
            LEFT JOIN (
                SELECT warehouse_id, product_id, SUM(-delta_quantity) AS total_sold
                FROM inventory_events
                WHERE event_type = 'sale' AND event_timestamp > now() - INTERVAL '%s days'
                GROUP BY warehouse_id, product_id
            ) s ON s.warehouse_id = c.warehouse_id AND s.product_id = c.product_id
            LEFT JOIN demand_baseline b
                ON b.warehouse_id = c.warehouse_id AND b.product_id = c.product_id
            -- WH-SYSTEM holds pipeline heartbeat events (scripts/load_real_data.py),
            -- never real stock - it must not generate purchase orders.
            WHERE c.warehouse_id <> 'WH-SYSTEM'
            """,
            (STOCKOUT_LOOKBACK_DAYS,),
        )
        rows = cur.fetchall()

    recommendations = []
    for row in rows:
        baseline = row["baseline_daily_demand"]
        daily_consumption, demand_source = rules.effective_daily_demand(
            float(baseline) if baseline is not None else None, float(row["total_sold"]), STOCKOUT_LOOKBACK_DAYS
        )
        if not rules.needs_reorder(row["quantity_on_hand"], daily_consumption):
            continue
        days_remaining = rules.days_until_stockout(row["quantity_on_hand"], daily_consumption)
        recommendations.append(
            ReorderRecommendation(
                warehouse_id=row["warehouse_id"],
                product_id=row["product_id"],
                quantity_on_hand=row["quantity_on_hand"],
                avg_daily_consumption=round(daily_consumption, 2),
                days_until_stockout=round(days_remaining, 1) if days_remaining is not None else None,
                recommended_reorder_quantity=rules.recommended_reorder_quantity(
                    row["quantity_on_hand"], daily_consumption
                ),
                demand_source=demand_source,
            )
        )

    recommendations.sort(key=lambda r: rules.reorder_priority(r.days_until_stockout, r.quantity_on_hand))
    return recommendations[:limit]
