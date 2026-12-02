"""Postgres writes for the Spark streaming job.

Uses psycopg2 upserts inside foreachBatch because Spark's JDBC writer only
supports append/overwrite, and every write here must be idempotent.
This module doesn't import pyspark, so it can be unit-tested without Spark.
"""

from __future__ import annotations

import os
import time

import psycopg2
import psycopg2.extras


def get_postgres_connection():
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", 5432)),
        dbname=os.environ.get("POSTGRES_DB", "inventory"),
        user=os.environ.get("POSTGRES_USER", "postgres"),
        password=os.environ.get("POSTGRES_PASSWORD", "postgres"),
    )


def run_with_pg_retry(fn, max_attempts: int = 6, base_delay_seconds: float = 2.0):
    """Retries fn() with exponential backoff on Postgres connection errors.

    An exception inside foreachBatch stops the streaming query, so a short
    database restart would otherwise take the whole job down. The default
    backoff (2+4+8+16+32 s) covers a restart without hiding a real outage.
    """
    last_exc = None
    for attempt in range(max_attempts):
        try:
            return fn()
        except psycopg2.OperationalError as e:
            last_exc = e
            if attempt < max_attempts - 1:
                time.sleep(base_delay_seconds * (2**attempt))
    raise last_exc


def upsert_inventory_events(conn, rows: list[dict]) -> set[str]:
    """Inserts events, skipping any idempotency_key already stored.

    Returns only the keys that were newly inserted. foreachBatch is
    at-least-once, so callers must update stock from this set, not from the
    whole batch, or a redelivered event would be counted twice.
    """
    if not rows:
        return set()
    with conn.cursor() as cur:
        returned = psycopg2.extras.execute_values(
            cur,
            """
            INSERT INTO inventory_events
                (event_id, idempotency_key, warehouse_id, product_id,
                 delta_quantity, event_type, event_timestamp)
            VALUES %s
            ON CONFLICT (idempotency_key) DO NOTHING
            RETURNING idempotency_key
            """,
            [
                (
                    r["event_id"],
                    r["idempotency_key"],
                    r["warehouse_id"],
                    r["product_id"],
                    r["delta_quantity"],
                    r["event_type"],
                    r["event_timestamp"],
                )
                for r in rows
            ],
            fetch=True,
        )
        inserted_keys = {row[0] for row in returned}
    conn.commit()
    return inserted_keys


def compute_net_deltas(rows: list[dict], inserted_keys: set[str]) -> dict[tuple[str, str], int]:
    """Sums delta_quantity per (warehouse_id, product_id), once per key.

    Skips keys from earlier batches (not in inserted_keys) and duplicate
    copies within this batch (seen_keys).
    """
    seen_keys: set[str] = set()
    net_deltas: dict[tuple[str, str], int] = {}
    for r in rows:
        key_id = r["idempotency_key"]
        if key_id not in inserted_keys or key_id in seen_keys:
            continue
        seen_keys.add(key_id)
        key = (r["warehouse_id"], r["product_id"])
        net_deltas[key] = net_deltas.get(key, 0) + r["delta_quantity"]
    return net_deltas


def apply_inventory_current_deltas(conn, net_deltas: dict[tuple[str, str], int]) -> None:
    if not net_deltas:
        return
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            """
            INSERT INTO inventory_current (warehouse_id, product_id, quantity_on_hand, last_updated)
            VALUES %s
            ON CONFLICT (warehouse_id, product_id) DO UPDATE SET
                quantity_on_hand = inventory_current.quantity_on_hand + EXCLUDED.quantity_on_hand,
                last_updated = now()
            """,
            [
                (warehouse_id, product_id, net_delta)
                for (warehouse_id, product_id), net_delta in net_deltas.items()
            ],
            template="(%s, %s, %s, now())",
        )
    conn.commit()


def upsert_window_aggregates(conn, rows: list[dict]) -> None:
    if not rows:
        return
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            """
            INSERT INTO inventory_window_aggregates
                (warehouse_id, product_id, window_start, window_end, net_delta, event_count)
            VALUES %s
            ON CONFLICT (warehouse_id, product_id, window_start) DO UPDATE SET
                net_delta = EXCLUDED.net_delta,
                event_count = EXCLUDED.event_count,
                computed_at = now()
            """,
            [
                (
                    r["warehouse_id"],
                    r["product_id"],
                    r["window_start"],
                    r["window_end"],
                    r["net_delta"],
                    r["event_count"],
                )
                for r in rows
            ],
        )
    conn.commit()


def insert_anomalies(conn, rows: list[dict]) -> None:
    if not rows:
        return
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            """
            INSERT INTO inventory_anomalies
                (anomaly_id, dedup_key, anomaly_type, warehouse_id, product_id, window_start, details)
            VALUES %s
            ON CONFLICT (dedup_key) DO NOTHING
            """,
            [
                (
                    r["anomaly_id"],
                    r["dedup_key"],
                    r["anomaly_type"],
                    r["warehouse_id"],
                    r["product_id"],
                    r.get("window_start"),
                    psycopg2.extras.Json(r["details"]),
                )
                for r in rows
            ],
        )
    conn.commit()
