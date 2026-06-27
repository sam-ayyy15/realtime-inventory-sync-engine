from unittest.mock import patch

import psycopg2
import pytest

from spark.utils import run_with_pg_retry


def test_succeeds_immediately_without_retry():
    calls = []
    result = run_with_pg_retry(lambda: calls.append(1) or "ok")
    assert result == "ok"
    assert len(calls) == 1


def test_retries_on_operational_error_and_eventually_succeeds():
    """Regression test: a brief Postgres outage (e.g. a container restart)
    used to kill the whole Spark streaming query and the driver process
    outright, since foreachBatch has no retry of its own - found via
    adversarial testing (docs/TROUBLESHOOTING.md, scenario 4c).
    """
    attempts = {"count": 0}

    def flaky():
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise psycopg2.OperationalError("server closed the connection unexpectedly")
        return "recovered"

    with patch("spark.utils.time.sleep") as mock_sleep:
        result = run_with_pg_retry(flaky, max_attempts=6, base_delay_seconds=2.0)

    assert result == "recovered"
    assert attempts["count"] == 3
    assert mock_sleep.call_count == 2  # slept before attempts 2 and 3, not after success


def test_raises_after_exhausting_all_attempts():
    def always_fails():
        raise psycopg2.OperationalError("connection refused")

    with patch("spark.utils.time.sleep"):
        with pytest.raises(psycopg2.OperationalError):
            run_with_pg_retry(always_fails, max_attempts=3, base_delay_seconds=2.0)


def test_non_operational_errors_are_not_retried():
    """A bug in our own upsert SQL shouldn't be masked by retrying it."""

    def raises_value_error():
        raise ValueError("not a connection problem")

    with pytest.raises(ValueError):
        run_with_pg_retry(raises_value_error, max_attempts=3)
