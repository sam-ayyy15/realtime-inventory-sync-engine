"""Daily tiering job: Postgres (hot, 7 days) -> DuckDB (warm, 30 days) ->
MinIO/S3 Parquet (cold, 1+ years).

Thresholds are read from the Airflow Variables "hot_to_warm_days" and
"warm_to_cold_days" (default 7 / 30) so they can be overridden for testing
(e.g. set to 0 to immediately move everything) without editing code.
"""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timedelta

import boto3
import duckdb
import psycopg2
from airflow.decorators import dag, task
from airflow.models import Variable
from botocore.exceptions import ClientError

DUCKDB_PATH = os.environ.get("DUCKDB_PATH", "/opt/airflow/duckdb/inventory_warm.duckdb")
MINIO_BUCKET = os.environ.get("MINIO_BUCKET", "inventory-cold")

WAREHOUSE_EVENT_COLUMNS = [
    "event_id",
    "idempotency_key",
    "warehouse_id",
    "product_id",
    "delta_quantity",
    "event_type",
    "event_timestamp",
]


def _hot_to_warm_days() -> int:
    return int(Variable.get("hot_to_warm_days", default_var=7))


def _warm_to_cold_days() -> int:
    return int(Variable.get("warm_to_cold_days", default_var=30))


def _get_postgres_connection():
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", 5432)),
        dbname=os.environ.get("POSTGRES_DB", "inventory"),
        user=os.environ.get("POSTGRES_USER", "postgres"),
        password=os.environ.get("POSTGRES_PASSWORD", "postgres"),
    )


def _get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.environ.get("MINIO_SECRET_KEY", "minioadmin"),
    )


def _ensure_bucket(s3_client, bucket: str) -> None:
    try:
        s3_client.head_bucket(Bucket=bucket)
    except ClientError:
        s3_client.create_bucket(Bucket=bucket)


@dag(
    dag_id="inventory_storage_tiering",
    description="Tiers inventory_events Postgres (hot) -> DuckDB (warm) -> MinIO Parquet (cold)",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
)
def inventory_storage_tiering():
    @task
    def tier_hot_to_warm() -> int:
        """Moves inventory_events older than hot_to_warm_days into DuckDB."""
        cutoff_days = _hot_to_warm_days()

        pg_conn = _get_postgres_connection()
        try:
            with pg_conn.cursor() as cur:
                # event_id is a uuid column in Postgres but a VARCHAR in
                # DuckDB; cast here once rather than juggling uuid.UUID vs
                # str on the Python side.
                select_columns = ["event_id::text"] + WAREHOUSE_EVENT_COLUMNS[1:]
                cur.execute(
                    f"""
                    SELECT {", ".join(select_columns)}
                    FROM inventory_events
                    WHERE event_timestamp < now() - INTERVAL '{cutoff_days} days'
                    """
                )
                rows = cur.fetchall()

            if not rows:
                return 0

            duck_conn = duckdb.connect(DUCKDB_PATH)
            try:
                duck_conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS inventory_events_warm (
                        event_id VARCHAR,
                        idempotency_key VARCHAR UNIQUE,
                        warehouse_id VARCHAR,
                        product_id VARCHAR,
                        delta_quantity INTEGER,
                        event_type VARCHAR,
                        event_timestamp TIMESTAMP
                    )
                    """
                )
                duck_conn.executemany(
                    f"""
                    INSERT INTO inventory_events_warm
                    VALUES ({", ".join(["?"] * len(WAREHOUSE_EVENT_COLUMNS))})
                    ON CONFLICT (idempotency_key) DO NOTHING
                    """,
                    rows,
                )
            finally:
                duck_conn.close()

            # Only delete from hot storage after the warm write has
            # committed, so a crash here just means the next run re-tries
            # the (now idempotent, ON CONFLICT-safe) insert.
            event_ids = [row[0] for row in rows]
            with pg_conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM inventory_events WHERE event_id::text = ANY(%s)",
                    (event_ids,),
                )
            pg_conn.commit()
            return len(rows)
        finally:
            pg_conn.close()

    @task
    def tier_warm_to_cold() -> int:
        """Exports inventory_events_warm rows older than warm_to_cold_days to
        a Parquet file in MinIO, then removes them from DuckDB.

        Export to S3 has no equivalent of Postgres's "INSERT ... ON CONFLICT"
        upsert, so a retry after a partial failure (or two runs racing) used
        to re-upload the same rows under a fresh random object key every
        time, silently duplicating data in cold storage with nothing to
        detect it later. Fixed by claiming each row's idempotency_key in a
        small DuckDB table first - only a row this run actually claimed
        (no other run got there first) is exported, mirroring the
        idempotency-key pattern `spark/utils.py` already uses for the
        hot-tier raw upsert. Note: DuckDB's RETURNING with ON CONFLICT DO
        NOTHING returns every attempted row, not just the ones actually
        inserted (unlike psycopg2/Postgres) - so "which rows did I just
        claim" is determined by re-reading back rows tagged with this run's
        own claimed_by marker, not by trusting RETURNING's output.
        """
        cutoff_days = _warm_to_cold_days()
        run_id = str(uuid.uuid4())

        duck_conn = duckdb.connect(DUCKDB_PATH)
        try:
            duck_conn.execute(
                """
                CREATE TABLE IF NOT EXISTS inventory_events_warm (
                    event_id VARCHAR,
                    idempotency_key VARCHAR UNIQUE,
                    warehouse_id VARCHAR,
                    product_id VARCHAR,
                    delta_quantity INTEGER,
                    event_type VARCHAR,
                    event_timestamp TIMESTAMP
                )
                """
            )
            duck_conn.execute(
                """
                CREATE TABLE IF NOT EXISTS inventory_events_cold_export_claims (
                    idempotency_key VARCHAR PRIMARY KEY,
                    claimed_by VARCHAR,
                    claimed_at TIMESTAMP DEFAULT now()
                )
                """
            )

            duck_conn.execute(
                f"""
                INSERT INTO inventory_events_cold_export_claims (idempotency_key, claimed_by)
                SELECT idempotency_key, '{run_id}' FROM inventory_events_warm
                WHERE event_timestamp < now() - INTERVAL '{cutoff_days} days'
                ON CONFLICT DO NOTHING
                """
            )
            claimed_keys = [
                row[0]
                for row in duck_conn.execute(
                    "SELECT idempotency_key FROM inventory_events_cold_export_claims WHERE claimed_by = ?",
                    [run_id],
                ).fetchall()
            ]

            if not claimed_keys:
                return 0

            # A claim is only useful if this run actually finishes the
            # export; if anything below fails (e.g. a transient S3 error),
            # release the claim so a retry can pick these rows up again
            # instead of leaving them claimed-by-a-dead-run forever.
            try:
                # DuckDB's COPY ... TO doesn't accept a parameterized
                # destination path (only the WHERE clause supports `?`
                # binding), and export_path is a uuid we generated
                # ourselves, not user input.
                export_path = f"/tmp/inventory_cold_export_{run_id}.parquet"
                duck_conn.execute(
                    f"""
                    COPY (
                        SELECT * FROM inventory_events_warm
                        WHERE idempotency_key = ANY(?)
                    ) TO '{export_path}' (FORMAT PARQUET)
                    """,
                    [claimed_keys],
                )

                s3 = _get_s3_client()
                _ensure_bucket(s3, MINIO_BUCKET)
                today = datetime.utcnow().strftime("%Y-%m-%d")
                object_key = f"inventory_events/{today}/part-{run_id}.parquet"
                s3.upload_file(export_path, MINIO_BUCKET, object_key)
                os.remove(export_path)

                duck_conn.execute(
                    "DELETE FROM inventory_events_warm WHERE idempotency_key = ANY(?)",
                    [claimed_keys],
                )
            except Exception:
                duck_conn.execute(
                    "DELETE FROM inventory_events_cold_export_claims WHERE claimed_by = ?",
                    [run_id],
                )
                raise
            return len(claimed_keys)
        finally:
            duck_conn.close()

    tier_hot_to_warm() >> tier_warm_to_cold()


inventory_storage_tiering()
