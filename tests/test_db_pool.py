from unittest.mock import MagicMock, patch

import pytest
from fastapi import HTTPException
from psycopg2.pool import PoolError, ThreadedConnectionPool

from api import db


def test_init_pool_uses_threaded_connection_pool(monkeypatch):
    """FastAPI runs sync handlers in threads, so the pool must be thread-safe."""
    monkeypatch.setenv("POSTGRES_HOST", "localhost")
    with patch("api.db.ThreadedConnectionPool") as mock_pool_cls:
        db.init_pool()
        assert mock_pool_cls.called
    db.close_pool()


def test_get_cursor_converts_pool_exhaustion_to_clean_503():
    fake_pool = MagicMock(spec=ThreadedConnectionPool)
    fake_pool.getconn.side_effect = PoolError("connection pool exhausted")
    db._pool = fake_pool

    with pytest.raises(HTTPException) as exc_info:
        with db.get_cursor():
            pass

    assert exc_info.value.status_code == 503
    db._pool = None
