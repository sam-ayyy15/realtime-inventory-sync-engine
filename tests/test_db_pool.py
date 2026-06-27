from unittest.mock import MagicMock, patch

import pytest
from fastapi import HTTPException
from psycopg2.pool import PoolError, ThreadedConnectionPool

from api import db


def test_init_pool_uses_threaded_connection_pool(monkeypatch):
    """Regression test: api/db.py used psycopg2.pool.SimpleConnectionPool,
    which has no internal lock. FastAPI runs sync route handlers in a real
    OS thread pool, so concurrent requests call getconn()/putconn() from
    multiple threads at once - confirmed via adversarial testing that this
    corrupts SimpleConnectionPool's bookkeeping and lets it hand out more
    connections than maxconn (25 concurrent requests against maxconn=10
    produced 27 actual Postgres connections). ThreadedConnectionPool adds
    the missing lock.
    """
    monkeypatch.setenv("POSTGRES_HOST", "localhost")
    with patch("api.db.ThreadedConnectionPool") as mock_pool_cls:
        db.init_pool()
        assert mock_pool_cls.called
    db.close_pool()


def test_get_cursor_converts_pool_exhaustion_to_clean_503():
    """Regression test: psycopg2.pool.PoolError (raised when every
    connection is genuinely in use - a real capacity limit, not a bug)
    used to propagate unhandled out of get_cursor(), turning into a bare
    500 instead of a clean, expected "try again" response.
    """
    fake_pool = MagicMock(spec=ThreadedConnectionPool)
    fake_pool.getconn.side_effect = PoolError("connection pool exhausted")
    db._pool = fake_pool

    with pytest.raises(HTTPException) as exc_info:
        with db.get_cursor():
            pass

    assert exc_info.value.status_code == 503
    db._pool = None
