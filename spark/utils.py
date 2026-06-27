"""Postgres helpers for the Spark Streaming job - kept free of any pyspark
import so compute_net_deltas is unit-testable without installing pyspark
into the host venv/CI (it only runs inside the Spark container).

Plain psycopg2 upserts inside foreachBatch, not Spark's JDBC writer: Spark's
JDBC writer only supports append/overwrite, not UPSERT, and the project guidelines
requires every write to be idempotent.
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
    """Retries fn() with exponential backoff on a transient Postgres
    connection failure.

    Confirmed via adversarial testing: a brief Postgres outage (e.g. a
    container restart) raises psycopg2.OperationalError inside foreachBatch,
    and Spark has no retry of its own for that - an uncaught exception
    there terminates the streaming query *and kills the whole driver
    process*, requiring a full manual restart. Total backoff with the
    defaults is ~2+4+8+16+32 = 62s, enough to ride out a typical restart
    without masking a genuinely dead database forever.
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
    """Inserts new events, skipping ones already seen by idempotency_key.

    Returns the idempotency_keys that were *actually* newly inserted.
    Callers must use this set (not the full input batch) to decide what
    to apply to inventory_current - otherwise a redelivered event (Spark's
    foreachBatch is at-least-once, so this happens after restarts) would
    be correctly rejected here but still double-counted in the running
    stock total.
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
    """Sums delta_quantity per (warehouse_id, product_id), counting each
    idempotency_key at most once.

    Two things can put the same idempotency_key in `rows` more than once:
    a redelivered event from a prior, already-committed batch (excluded
    by not being in `inserted_keys`) and two copies of the same event
    landing in *this same* micro-batch (excluded by `seen_keys` - relying
    on `inserted_keys` membership alone isn't enough, since both copies
    share one key and so both pass that check).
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
