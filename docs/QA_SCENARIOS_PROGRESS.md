# Adversarial QA pass - progress tracker

A systematic, multi-session testing pass: 10 real-world failure scenarios run against the live pipeline, fixing whatever breaks. Bugs found/fixed are written up in detail in `docs/TROUBLESHOOTING.md` under "Adversarial testing round" - this file just tracks which scenarios are done.

Rule for this exercise: each scenario only starts on explicit user command ("scenario N ready") - don't auto-proceed to the next one.

## Status

| # | Scenario | Status | Bugs found |
|---|---|---|---|
| 1 | Duplicate/replay event idempotency stress test | Done | `inventory_current` double-count (cross-batch + within-batch); flaky `kafka-python-ng` broker version probe |
| 2 | Malformed/garbage data injection directly to Kafka | Done | Poison-pill JSON crash; missing `group_id` causing full-topic replay on every restart |
| 3 | Burst traffic / volume spike under load | Done | None found - system held up (lag drained, no slow batches, no loss, anomaly detection fired correctly) |
| 4a | SIGKILL validator mid-batch, verify recovery | Done | None found - recovered cleanly, no silent loss |
| 4b | SIGKILL Spark mid-stream, verify checkpoint resume | Done | **Major**: Spark checkpoint/Postgres-write desync causing silent permanent data loss. Remediated for this instance (checkpoint wipe + reprocess); not yet given a systemic fix (see "Open follow-ups" below) |
| 4c | Postgres container restart while validator+Spark running | Done | **Major**: brief Postgres restart killed the entire Spark driver process (`[STREAM_FAILED]` on all 3 queries, no retry logic) and the API returned an unhandled 500. Fixed via `run_with_pg_retry()` (exponential backoff in Spark) and catching `OperationalError` in `api/db.py` (clean 503 + discard the dead pooled connection) |
| 5 | Extreme/edge numeric values through API rules | Done | Negative `limit` on `/reorder-recommendations` silently returned almost the entire list (Python negative-slice semantics) instead of erroring |
| 6 | SQL-injection / special characters in API path params | Done | NUL byte in a path param crashed the API with an unhandled 500 (psycopg2 rejects NUL bytes; nothing caught it). SQL injection itself was never exploitable - all queries are parameterized |
| 7 | Concurrent API load test (connection pool) | Done | **Major**: `SimpleConnectionPool` isn't thread-safe; concurrent FastAPI requests corrupted its bookkeeping and let it open 27 actual Postgres connections against a `maxconn=10` pool. Fixed via `ThreadedConnectionPool` + a clean 503 on genuine exhaustion |
| 8 | Stream-join boundary cases (qty mismatch, watermark edge) | Done | Split/partial fulfillment (sum matches order qty but no single delta event does) falsely flagged as `unfulfilled_order` - documented, not fixed (needs a schema change, see "Open follow-ups"). Watermark grace boundary (inclusive `<=`) and genuine qty-mismatch detection both verified correct |
| 9 | Airflow tiering race condition (rapid double-trigger) | Done | **Major**: `tier_warm_to_cold` silently duplicated cold-storage Parquet exports on any concurrent run or ordinary retry (no idempotency check on the S3 upload). Fixed via a DuckDB claims table (claim-before-export pattern). `tier_hot_to_warm`'s DuckDB DDL-lock crash on concurrency is a known, accepted, self-healing-via-retry characteristic (no data loss) |
| 10 | Clock skew (future-dated and very stale events) | Done | **Major**: a single future-dated event silently poisoned Spark's watermark, blinding window-based anomaly detection for *every* warehouse/product (not just the bad one) until real time caught up. Fixed by rejecting implausible future timestamps in the validation layer (`max_future_skew_minutes`). Stale events and the freshness gate were already correct. Bonus find during live recovery: Spark's Kafka AdminClient can hang indefinitely against Redpanda on cold start - fixed via `spark.sql.streaming.kafka.useDeprecatedOffsetFetching=true`, now in the documented spark-submit command |

## Open follow-ups (not yet acted on)

- **[Resolved Dec 2026: `scripts/generate_report.py` now reconciles every stock position against an offline batch recount on every demo run.]** No reconciliation check exists for the Spark checkpoint/Postgres desync class of bug (4b). A periodic job comparing the `warehouse.inventory.delta.validated` topic's high-watermark against `inventory_events` row count (or a Spark-side processed-offset metric) would catch this automatically instead of requiring someone to notice. Not implemented.
- **[Resolved Dec 2026: `run_pipeline.py` resets demo state before every run.]** Test data pollution: a handful of synthetic test rows from these scenarios live in `inventory_events`/`inventory_current`/`inventory_anomalies` (e.g. `WH-005/SKU-BURST-TEST`, anything with `idempotency_key` starting with `DUPLICATE-TEST`, `MALFORMED-TEST`, `BURST-SINGLE-`, `BURST-MULTI-`). Harmless for further testing (synthetic data only) but worth a cleanup pass before any final demo. (Scenario 5's own `WH-EDGE`/`EDGE-TEST-*` rows were already cleaned up at the end of that scenario.)
- `rules.stockout_risk_level` (exclusive `<` at its thresholds) and `rules.needs_reorder` (inclusive `<=` at its threshold) disagree about whether landing exactly on a threshold counts as crossing it. Found in scenario 5; not fixed because it's a product-judgment call, not a clear bug - see `docs/TROUBLESHOOTING.md`.
- **[Resolved Dec 2026: optional `order_id` added to the delta schema; the join matches on it.]** The order<->inventory stream join (`spark/inventory_pipeline.py`) couldn't recognize a split/partial fulfillment and raises a false-positive `unfulfilled_order` anomaly for it. Found in scenario 8; fixing it properly needs an optional `order_id` field added to the `warehouse.inventory.delta` Avro schema plus producer + join changes - declined as a sign-off-required schema change rather than done unprompted. See `docs/TROUBLESHOOTING.md`. Not currently triggered by the live synthetic producer (always fulfills 1:1).

## How to resume

All 10 scenarios are done - this section is kept for restarting the pipeline after a break, not for continuing the QA pass.

1. Check `docker compose ps` - all 10 containers should already exist from earlier sessions; bring them up with `docker compose up -d` if stopped.
2. Validator and Spark are NOT containerized - they run as host processes (`python -m validation.validator_service` and the `spark-submit ...` command in the project's Commands section, run via `docker exec` into the `spark` container - note the `spark.sql.streaming.kafka.useDeprecatedOffsetFetching=true` flag added during scenario 10 is required for a reliable cold start against Redpanda, see `docs/TROUBLESHOOTING.md`). Check `ps aux | grep python` and `docker exec inventory-spark bash -c "ps aux | grep SparkSubmit"` to see if they're still running; if not, restart them.
