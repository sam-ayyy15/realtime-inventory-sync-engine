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
    # ThreadedConnectionPool, not SimpleConnectionPool: FastAPI runs sync
    # route handlers in a real OS thread pool, so concurrent requests call
    # getconn()/putconn() from multiple threads at once. SimpleConnectionPool
    # has no internal lock - concurrent access corrupts its bookkeeping and
    # lets it hand out more connections than maxconn (confirmed: 25
    # concurrent requests against maxconn=10 produced 27 actual Postgres
    # connections). ThreadedConnectionPool adds the lock SimpleConnectionPool
    # is missing.
    kwargs = dict(
        minconn=1,
        maxconn=10,
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", 5432)),
        dbname=os.environ.get("POSTGRES_DB", "inventory"),
        user=os.environ.get("POSTGRES_USER", "postgres"),
        password=os.environ.get("POSTGRES_PASSWORD", "postgres"),
    )
    # docker-compose's `depends_on` only waits for the postgres container to
    # start, not for it to actually accept connections yet - confirmed live:
    # the API crashed on startup with "connection refused" while Postgres was
    # still a few seconds from ready, and uvicorn doesn't retry a failed
    # lifespan startup. Retry with backoff here for the same reason
    # get_cursor() already retries mid-stream Postgres outages below.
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
        # All maxconn connections are genuinely in use - a real capacity
        # limit, not a bug. 503 (try again shortly) instead of letting
        # PoolError surface as an unhandled 500.
        raise HTTPException(status_code=503, detail="Too many concurrent requests; try again shortly.")

    broken = False
    try:
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                yield cur
            conn.commit()
        except OperationalError:
            # Postgres being briefly unreachable (e.g. a container restart)
            # used to surface as an unhandled 500 - confirmed via adversarial
            # testing. A pooled connection that was open when Postgres went
            # away is now dead too, so it must be discarded (close=True)
            # rather than returned to the pool, or the next request would
            # just pull the same broken connection back out.
            broken = True
            raise HTTPException(status_code=503, detail="Database temporarily unavailable; try again shortly.")
    finally:
        _pool.putconn(conn, close=broken)
