from __future__ import annotations

import os
import time
from contextlib import contextmanager

import psycopg2.extras
from fastapi import HTTPException
from psycopg2 import OperationalError
from psycopg2.pool import PoolError, ThreadedConnectionPool

_pool: ThreadedConnectionPool | None = None


def init_pool() -> None:
    global _pool
    # FastAPI runs sync handlers in a thread pool, so the pool must be thread-safe.
    kwargs = dict(
        minconn=1,
        maxconn=10,
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", 5432)),
        dbname=os.environ.get("POSTGRES_DB", "inventory"),
        user=os.environ.get("POSTGRES_USER", "postgres"),
        password=os.environ.get("POSTGRES_PASSWORD", "postgres"),
    )
    # Postgres may still be starting when the API starts, so retry with backoff.
    last_exc: OperationalError | None = None
    for attempt in range(10):
        try:
            _pool = ThreadedConnectionPool(**kwargs)
            return
        except OperationalError as exc:
            last_exc = exc
            time.sleep(min(2**attempt, 10))
    raise last_exc


def close_pool() -> None:
    global _pool
    if _pool is not None:
        _pool.closeall()
        _pool = None


@contextmanager
def get_cursor():
    assert _pool is not None, "call init_pool() first"
    try:
        conn = _pool.getconn()
    except PoolError:
        # Pool exhausted: tell the client to retry rather than returning a 500.
        raise HTTPException(status_code=503, detail="Too many concurrent requests; try again shortly.")

    broken = False
    try:
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                yield cur
            conn.commit()
        except OperationalError:
            # The connection is dead; discard it instead of returning it to the pool.
            broken = True
            raise HTTPException(status_code=503, detail="Database temporarily unavailable; try again shortly.")
    finally:
        _pool.putconn(conn, close=broken)
