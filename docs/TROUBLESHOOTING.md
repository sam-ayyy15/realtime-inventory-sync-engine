# Troubleshooting

Problems found while building and testing the pipeline, with their causes and fixes.

## Setup

### `kafka-python` fails on Python 3.12

- **Symptom:** `ModuleNotFoundError: No module named 'kafka.vendor.six.moves'`.
- **Cause:** `kafka-python` is unmaintained and its bundled `six` doesn't work on Python 3.12.
- **Fix:** use the maintained fork `kafka-python-ng` (same `kafka` import).

### Spark needs `winutils.exe` on Windows

- **Symptom:** `HADOOP_HOME and hadoop.home.dir are unset` when a streaming query creates its checkpoint.
- **Cause:** Hadoop needs `winutils.exe` for file permissions on Windows, and PySpark doesn't include it.
- **Fix:** run Spark in a Linux container (`apache/spark:3.5.7-python3`).

### Kafka clients inside a container reconnect to the wrong address

- **Symptom:** Spark connected to Redpanda, then every fetch failed.
- **Cause:** Kafka clients reconnect to the address the broker *advertises*. Redpanda advertised `localhost`, which inside the Spark container means the Spark container itself.
- **Fix:** two listeners. Containers use `redpanda:9092`, host processes use `localhost:19092`.

### Spark hangs on startup against Redpanda

- **Symptom:** streaming queries sometimes never started. A thread dump showed them waiting forever in `KafkaOffsetReaderAdmin.listOffsets`.
- **Cause:** a compatibility gap between Spark's AdminClient-based offset reader and this Redpanda version.
- **Fix:** `spark.sql.streaming.kafka.useDeprecatedOffsetFetching=true`, which uses the consumer-based offset reader instead.

### Git Bash rewrites container paths

- **Symptom:** `docker exec inventory-spark /opt/spark/bin/spark-submit` failed with `C:/Program Files/Git/opt/spark/...`.
- **Cause:** Git Bash converts Unix-style paths to Windows paths before calling `docker.exe`.
- **Fix:** set `MSYS_NO_PATHCONV=1`, or run the commands from PowerShell.

## Failure testing

Duplicates, malformed messages, hard kills, a database restart, concurrent load and clock skew were injected into the running system.

### A redelivered event was counted twice in current stock

- **Symptom:** sending the same event twice doubled the stock change, although `inventory_events` stored it once.
- **Cause:** stock was updated from every row in the micro-batch, including duplicates.
- **Fix:** `upsert_inventory_events` returns only the newly inserted keys (`ON CONFLICT DO NOTHING RETURNING`), and `compute_net_deltas` also removes duplicates within a batch.

### The Kafka client's version probe was unreliable

- **Symptom:** `NoBrokersAvailable` against a healthy broker, on 2 of 3 attempts.
- **Cause:** the client's automatic API-version check timed out intermittently.
- **Fix:** set `api_version=(3, 4, 1)` explicitly on every client.

### One invalid message crashed the validator on every restart

- **Symptom:** sending non-JSON bytes stopped the validator, and it crashed again on the same message after each restart.
- **Cause:** JSON was decoded in the consumer's `value_deserializer`, which runs inside the client library where the error can't be caught. The message's offset was never committed.
- **Fix:** decode inside the message loop and send invalid messages to the DLQ.

### The validator re-read the whole topic on every restart

- **Cause:** no `group_id`, so no offsets were committed.
- **Fix:** `group_id="inventory-validator"`.

### Spark lost data after being force-killed

- **Symptom:** after `kill -9` and a restart, Spark's checkpoint marked the whole topic as processed, but ~5,200 events were missing from Postgres.
- **Cause:** the checkpoint and the Postgres write are not atomic, so a hard kill can record a batch as done before its write completes.
- **Fix:** recovered by deleting the checkpoints and reprocessing the topic; the idempotent writes prevented duplicates. Stop Spark with SIGTERM, not SIGKILL. The run report now reconciles every stock level against a batch recount, so this kind of gap is detected.

### The API connection pool exceeded its limit under load

- **Symptom:** 25 concurrent requests opened 27 Postgres connections with `maxconn=10`.
- **Cause:** `SimpleConnectionPool` isn't thread-safe, and FastAPI runs sync handlers in threads.
- **Fix:** `ThreadedConnectionPool`. An exhausted pool now returns `503` instead of `500`.

### A Postgres restart stopped the Spark job and caused API 500s

- **Cause:** neither component handled a temporary database outage. An exception inside `foreachBatch` stops the streaming query.
- **Fix:** Spark retries Postgres writes with exponential backoff (~60 s in total). The API discards broken connections and returns `503`. Both now recover without intervention.

### A negative `limit` returned almost every result

- **Cause:** `recommendations[:-1]` slices from the end.
- **Fix:** `Query(50, ge=1)`, so non-positive values return `422`.

### A NUL byte in a path parameter returned 500

- **Cause:** psycopg2 rejects NUL bytes with a `ValueError`. (Queries are parameterized, so SQL injection wasn't possible.)
- **Fix:** path parameters must match `^[A-Za-z0-9_-]+$`, otherwise `422`.

### One future-dated event blocked window processing for every product

- **Symptom:** after an event dated 6 hours ahead, new events for every warehouse and product stopped appearing in the window aggregates.
- **Cause:** Spark's watermark follows the latest event time seen across the whole stream, so one future timestamp made every real event "late".
- **Fix:** the validator rejects events more than 5 minutes in the future (`event_timestamp_too_far_in_future`). Recovering the running job also required deleting the affected checkpoints, because the watermark is stored there.

### Split fulfilments were reported as unfulfilled

- **Cause:** orders were matched to fulfilments by warehouse, product and exact quantity, so a fulfilment split into two events never matched.
- **Fix:** added an optional `order_id` to the event schema (a backward-compatible change) and join on it.

## Real-data replay

### Not enough memory for the full stack

- **Symptom:** containers stalled and WSL swap reached 100%.
- **Cause:** on an 8 GB Windows laptop, Docker gets about 3.5 GB, less than the original stack needed.
- **Fix:** the stack was reduced to five services (see "Simplifying the project"); it now uses about 1.2 GB.

### Another project's container held a required port

- **Fix:** `run_pipeline.py` checks every port before starting and names the container that holds it.

### The runner reported results before the run had finished

- **Cause:** it waited only for the API to report fresh data, which happens after the first micro-batch, and its queries also picked up rows from earlier runs.
- **Fix:** every id carries a per-run suffix, and the runner waits until this run's row counts match the manifest. Each run starts from empty tables and topics.

### Stock went negative

- **Cause:** there was no opening stock, so every sale took stock below zero.
- **Fix:** load an opening stock snapshot before replaying changes. Reorder calculations use a historical demand baseline instead of a few hours of sales.

### Replayed fulfilments were dropped as late

- **Cause:** Spark ignores inputs with no data when computing the watermark. The replayed orders arrived immediately; the fulfilments arrived a few seconds later, after validation. The orders alone moved the watermark hours ahead.
- **Fix:** for a replay, start Spark after the validator has processed every event. Live traffic doesn't have this problem.

## Simplifying the project

The project originally also had Airflow, DuckDB and MinIO (storage tiering), Prometheus, Grafana, dbt, Great Expectations and synthetic data producers, in 10 containers. Most of these weren't exercised by the demo: a one-day replay never produces data old enough to tier.

Removed:

- **Airflow, DuckDB, MinIO.** In production, a daily job would move rows older than 7 days to Parquet on S3.
- **Prometheus, Grafana, postgres-exporter.** The validator still exposes Prometheus-format metrics at `/metrics`.
- **dbt.** It overlapped with the run report's checks.
- **Great Expectations.** It's designed for validating whole tables; the validator needs a few per-event checks with a reason for each. Replaced by `validation/event_rules.py`.
- **Synthetic data and producers.** Replaced by the real-data replay.
- **`/stockout-prediction`.** Its data is included in `/reorder-recommendations`.

Result: 5 containers, about 1.2 GB of memory, and all end-to-end checks still pass with the same results.
