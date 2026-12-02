# Troubleshooting

Real issues hit while building this pipeline, in the order they came up. Kept here instead of fixed silently because each one is the kind of thing an interviewer might ask "how did you find that" about.

## `kafka-python` breaks on Python 3.12

**Symptom:** `ModuleNotFoundError: No module named 'kafka.vendor.six.moves'` on `from kafka import KafkaProducer`.

**Cause:** `kafka-python` is unmaintained and its vendored `six` shim doesn't work on Python 3.12.

**Fix:** Switched to `kafka-python-ng`, the maintained fork - same `kafka` import path, drop-in replacement. See [requirements.txt](../requirements.txt).

## Spark Structured Streaming needs `winutils.exe` on Windows

**Symptom:** `java.io.FileNotFoundException: HADOOP_HOME and hadoop.home.dir are unset` the moment a streaming query tries to create its checkpoint directory.

**Cause:** Hadoop's `Shell` class shells out to `winutils.exe` for filesystem permission operations on Windows, and PySpark doesn't ship it.

**Fix:** Run Spark in a Linux container (`apache/spark:3.5.7-python3`) instead of natively on Windows. Considered fetching `winutils.exe` from the community mirror everyone uses (`cdarlint/winutils`), but pulling and executing a third-party binary wasn't something to do without asking first - containerizing Spark sidesteps the problem entirely and is closer to how Spark actually runs in production anyway.

## Kafka clients reconnect to the wrong address from inside a container

**Symptom:** A consumer running inside the Spark container could resolve `redpanda` and complete its initial connection, but every subsequent fetch failed.

**Cause:** Kafka's protocol has the broker *advertise* an address in its metadata response, and clients reconnect to *that* address for all further requests - not the one they originally dialed. Redpanda was advertising `localhost:9092`, which means "this container" from inside the Spark container, not the Redpanda container.

**Fix:** Configured two listeners - `internal` advertised as `redpanda:9092` for other containers, `external` advertised as `localhost:19092` for host-side processes. See the `redpanda` service in [docker-compose.yml](../docker-compose.yml).

## A directory named the same as a Python package shadows it

**Symptom:** `AttributeError: module 'duckdb' has no attribute 'connect'` inside the Airflow container, even though `duckdb` was (apparently) installed.

**Cause:** A bind-mounted host directory was placed at `/opt/airflow/duckdb`. Python's namespace-package mechanism found that empty directory on `sys.path` and treated it as the `duckdb` module, shadowing the real installed package.

**Fix:** Renamed the mount target to `/opt/airflow/duckdb_data`. General lesson: never name a data directory the same as a package you import.

## A wrapper script silently blocks `pip install` as root

**Symptom:** `pip install duckdb boto3 psycopg2-binary` as root in the Airflow container printed a warning and exited 1 - and then, confusingly, the *next* container restart showed no pip output at all and the packages were still missing.

**Cause:** The official Airflow image ships a `pip` wrapper at `/root/bin/pip` that refuses to run as root: it prints "You are running pip as root. Please use 'airflow' user to run pip!" and exits 1 without attempting an install. Since the container's startup command ran as root, every install attempt silently no-op'd.

**Fix:** Install as the `airflow` user specifically (`su airflow -c "pip install ..."`), since that's also the user that actually executes DAG tasks - installing into root's site-packages wouldn't have helped even if it had worked.

## `dbt-postgres` alone can resolve `dbt-core` to an unstable alpha

**Symptom:** `dbt --version` reported `dbt-core 2.0.0-alpha.2`.

**Cause:** `dbt-postgres==1.8.2` doesn't pin an exact `dbt-core` version, so pip resolved to the newest available `dbt-core` at install time - which happened to be a 2.0 pre-release.

**Fix:** Pin `dbt-core==1.8.7` explicitly alongside `dbt-postgres==1.8.2` in [requirements.txt](../requirements.txt).

## A postgres_exporter custom metric's actual name didn't match assumptions

**Symptom:** Alert rules referencing `pg_pipeline_freshness_seconds` never fired (or evaluated to "no data") even though the underlying SQL query was running fine.

**Cause:** Assumed prometheuscommunity/postgres-exporter prefixes every custom query metric with `pg_`. In the installed version it doesn't - the metric name is exactly `<query_key>_<column>`, no extra prefix.

**Fix:** Checked the actual `/metrics` output (`curl localhost:9187/metrics | grep freshness`) instead of assuming, and corrected [monitoring/alert_rules.yml](../monitoring/alert_rules.yml) and the Grafana dashboard to use the real metric names.

## Git Bash mangles container-internal paths

**Symptom:** `docker exec inventory-spark /opt/spark/bin/spark-submit ...` failed with `stat C:/Program Files/Git/opt/spark/bin/spark-submit: no such file or directory`.

**Cause:** MSYS2's automatic path translation rewrites anything that looks like a Unix absolute path into a Windows path before handing it to a native exe like `docker.exe` - even when the path is meant to be resolved *inside the container*, not on the host.

**Fix:** Prefix the command with `MSYS_NO_PATHCONV=1` whenever a `docker exec`/`docker run` argument is a container-side absolute path.

## Docker Desktop doesn't survive a host reboot/sleep automatically

**Symptom:** Every command in a fresh session started failing with `failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine`.

**Cause:** Docker Desktop's engine isn't running until the Docker Desktop application itself is launched - it doesn't auto-start as a background Windows service in this setup.

**Fix:** `Start-Process "C:\Program Files\Docker\Docker\Docker Desktop.exe"`, then poll `docker info` until it succeeds before running anything else. Came up twice across the build; worth checking first if a session opens with everything mysteriously broken.

## Adversarial testing round (post-build QA pass)

After the pipeline was feature-complete, we ran a series of deliberate failure-injection scenarios (duplicate events, malformed data, traffic bursts, hard kills) against the live system. Found 6 more real bugs this way - the kind that don't show up until you actually try to break things.

### `inventory_current` double-counts a redelivered event

**Symptom:** Sending the exact same event twice (same `idempotency_key`) inflated `quantity_on_hand` by 2x the delta, even though `inventory_events` correctly stored only one row.

**Cause:** `apply_inventory_current_deltas` in `spark/utils.py` summed every row in a Spark micro-batch blindly, with no idempotency check at all. First fix attempt checked "is this key in the set of newly-inserted keys" - which still failed when *two copies of the same event landed in one micro-batch*, since both copies share one key and both pass that membership check.

**Fix:** `upsert_inventory_events` now returns the keys that were actually newly inserted (`INSERT ... ON CONFLICT DO NOTHING RETURNING idempotency_key`), and `compute_net_deltas` (a new, pure, unit-tested function in `spark/utils.py`) dedupes by key *within* the batch too before summing - catches both the cross-batch and within-batch duplicate case.

### `kafka-python-ng`'s automatic broker version probe is flaky

**Symptom:** `KafkaProducer(bootstrap_servers=...)` failed with `NoBrokersAvailable` on 2 of 3 attempts against a healthy, reachable Redpanda broker.

**Cause:** The client's automatic API-version detection handshake intermittently times out under load.

**Fix:** Pin `api_version=(3, 4, 1)` explicitly on every producer/consumer in the codebase, skipping the probe entirely.

### Validator crashes permanently on a single malformed (non-JSON) message - a poison pill

**Symptom:** Sending raw garbage bytes (not valid JSON) to the raw topic crashed the validator outright.

**Cause:** `value_deserializer=lambda v: json.loads(...)` ran *inside* kafka-python's internal fetch/iterator machinery. A `JSONDecodeError` there happens before the message ever reaches the application's message loop, so no try/except around that loop can catch it. Worse: the offset for that message never gets marked consumed, so restarting hits the exact same message and crashes again, forever.

**Fix:** Removed the deserializer callbacks entirely; `validation/validator_service.py` now consumes raw bytes and decodes manually inside the loop (`_safe_decode_json`/`_safe_decode_key`), routing anything undecodable to the DLQ with a `raw_bytes_preview` instead of crashing.

### Validator had no `group_id` - every restart replayed the entire topic

**Symptom:** Discovered while verifying the poison-pill fix: `validator_events_processed_total` jumped straight to several thousand on every restart, no matter how little new data existed.

**Cause:** No `group_id` was ever passed to `KafkaConsumer`. Without one, kafka-python disables consumer-group coordination entirely - no offsets are ever committed, so `auto_offset_reset="earliest"` applies fresh on every single startup.

**Fix:** Added `group_id="inventory-validator"`. Verified via Redpanda's own consumer-group state (`rpk group describe`) showing `LAG=0` and a stable committed offset across restarts.

### Spark's checkpoint can silently desync from the actual Postgres writes after a hard kill - permanent, undetectable data loss

**Symptom:** `kill -9` on the Spark driver mid-stream, then restart: the job's checkpoint (offset log *and* commit log) recorded the entire topic as fully processed, but Postgres was missing ~5,200 events that should have been there. The job came back up healthy (confirmed via thread dump - `kill -3` showed all query threads idle in the normal between-batch sleep, not hung) and just sat there believing there was nothing left to do.

**Cause:** Spark's foreachBatch checkpoint contract assumes the sink's write and the commit-log entry are effectively atomic. They aren't, for a plain JDBC/psycopg2 write under abrupt process termination - there's a window where the commit can be recorded without the corresponding write having durably completed (or vice versa across multiple kills over a long session). Once committed, Spark will never revisit that batch.

**Fix - for this instance:** stopped the job, deleted the checkpoint directories (`/tmp/spark-checkpoints/*`), and restarted so it reprocessed the whole topic from `earliest`. Safe specifically *because* of the idempotency fixes above - verified `count(*) == count(DISTINCT idempotency_key)` afterward (no duplication) and that `inventory_current`/`inventory_window_aggregates`/`inventory_anomalies` were unchanged (already-applied events were correctly skipped, only the genuinely-missing ones were backfilled).

**General takeaway:** prefer graceful shutdown (SIGTERM with a real grace period) over SIGKILL for Spark in any environment where this matters. More importantly, this class of drift is invisible until you go looking for it - a periodic reconciliation check (topic high-watermark vs. downstream row count) would catch it; nothing in the pipeline currently does this automatically.

### API's Postgres connection pool isn't actually thread-safe

**Symptom:** 25 concurrent requests fired at the API, each holding a connection open for 2 seconds, against a pool configured with `maxconn=10`. All 25 "succeeded" - but checking `pg_stat_activity` directly showed **27 actual Postgres backend connections**, not 10.

**Cause:** `api/db.py` used `psycopg2.pool.SimpleConnectionPool`, which keeps no internal lock around its bookkeeping (`self._used`/`self._pool`). FastAPI runs synchronous route handlers in a real OS thread pool, so concurrent requests call `getconn()`/`putconn()` from multiple threads simultaneously. Two threads can both read "9 connections in use, below maxconn=10" before either writes back the incremented count, and both proceed to open a new connection - the limit is silently not enforced under real concurrency. In production this risks exhausting Postgres's own `max_connections` (50 here), which would take down every service sharing that database, not just the API.

**Fix:** Switched to `psycopg2.pool.ThreadedConnectionPool`, which adds the lock `SimpleConnectionPool` is missing. Re-ran the same test after the fix: capped at the correct count (the only connections beyond `maxconn` in the after-fix measurement were pre-existing idle connections from earlier, unrelated test sessions). Also added handling for the case where the pool is *genuinely* exhausted (more real concurrent load than capacity) - `psycopg2.pool.PoolError` used to propagate unhandled out of `get_cursor()` as a bare 500; it's now caught and turned into a clean `503 Too many concurrent requests`.

### A brief, routine Postgres restart kills the entire Spark job - and the API returns a raw 500

**Symptom:** `docker restart inventory-postgres` while the validator and Spark were both actively processing traffic. Two separate failures: (1) the API's `/health` endpoint returned an unhandled `500` with a raw psycopg2 traceback during the few-second outage window; (2) Spark's log showed `[STREAM_FAILED]` for all three streaming queries, and the entire `spark-submit` JVM process exited - not just an internal retry, total job death requiring a full manual restart.

**Cause:** Neither layer had any tolerance for a transient database outage, even though a Postgres restart is a completely routine operational event (minor version bump, planned maintenance, even just a healthcheck-triggered restart).
- API: `db.get_cursor()` didn't catch `psycopg2.OperationalError`, so it surfaced as a bare 500 instead of a clean, expected error.
- Spark: `foreachBatch` has no retry of its own. An uncaught exception inside the Python callback terminates the streaming query outright, and that propagates to killing the whole driver process.

**Fix:**
- API (`api/db.py`): catch `OperationalError` in `get_cursor()`, discard the now-dead pooled connection (`putconn(conn, close=True)` - a connection that was open when Postgres restarted is dead and must not be handed to the next request), and return a clean `503 Database temporarily unavailable; try again shortly`. Verified live: during a restart, `/health` now returns `503` and recovers to `200` within ~2 seconds of Postgres coming back, instead of crashing.
- Spark (`spark/utils.py`): added `run_with_pg_retry()`, wrapping each `foreachBatch` callback's connect-and-write logic with exponential backoff (6 attempts, ~62s total) on `OperationalError` specifically (so a real bug in our SQL still fails fast, not masked by retrying it). Verified live: same restart, same traffic - this time the Spark driver process stayed alive throughout, no `STREAM_FAILED` in the log, and `inventory_events` showed a fresh write timestamped *after* the restart, with zero manual intervention.

### `/reorder-recommendations?limit=` accepts negative values and silently misbehaves

**Symptom:** `GET /reorder-recommendations?limit=-1` returned almost the entire result set (one row short of all of it) instead of an error or an empty list.

**Cause:** `get_reorder_recommendations` (`api/app.py`) used a bare `limit: int = 50` and applied it as `recommendations[:limit]`. Python list slicing treats a negative index as "count from the end," so `[:-1]` means "everything except the last element" - the opposite of what a caller passing a negative limit would expect.

**Fix:** Constrained the parameter with FastAPI's `Query(50, ge=1)` so non-positive values are rejected with `422` before the route body (and the DB pool) ever runs. Regression test in `tests/test_api_freshness.py::test_reorder_recommendations_rejects_non_positive_limit`.

**Also tested in this pass, no bugs found:** `quantity_on_hand` at `INT4` min/max (`-2147483648`/`2147483647`), negative on-hand (oversold past zero), near-zero `daily_consumption` against very large stock (no float overflow, no `inf`/`NaN` serialization issue), and non-numeric/float/`NaN` `limit` values (FastAPI/pydantic already rejects these with a clean `422`).

**Noted but not changed:** `rules.stockout_risk_level` uses strict `<` at its day thresholds (exactly `3.0` days returns `"warning"`, not `"critical"`; exactly `7.0` returns `"ok"`, not `"warning"`), while `rules.needs_reorder` uses `<=` at its threshold (inclusive). The two functions are inconsistent about whether hitting a threshold exactly counts as crossing it. Not a crash and arguably a defensible reading either way, so left as-is pending a product decision rather than guessed at.

### A NUL byte in a path param crashes the API with an unhandled 500

**Symptom:** `GET /inventory/WH-001/<product_id containing a literal NUL byte>` returned a bare `500 Internal Server Error` instead of a 404.

**Cause:** `warehouse_id`/`product_id` path params were plain `str` with no format constraint, so a NUL byte reached `cur.execute(..., (warehouse_id, product_id))` unfiltered. psycopg2 raises `ValueError: A string literal cannot contain NUL (0x00) characters` from inside `execute()`, which nothing caught - it propagated past FastAPI's normal exception handling as an unhandled error.

**Note - this was not a SQL injection vulnerability.** Every query in `api/app.py` already uses parameterized `%s` placeholders, so quote characters, `OR '1'='1'`, `UNION SELECT`, `; DROP TABLE ...; --`, etc. were never actually exploitable - psycopg2 escapes them correctly and they just produced a normal `404 Not Found` (no matching row). The NUL byte is a separate, narrower issue: a value parameterized-but-still-invalid for Postgres's wire protocol.

**Fix:** Added `ID_PATTERN = r"^[A-Za-z0-9_-]+$"` (matching the `WH-001`/`SKU-00001` format every producer emits - see `producers/`) and applied it via `Path(pattern=ID_PATTERN)` on `warehouse_id`/`product_id` in `api/app.py`. Out-of-format input (NUL bytes, quotes, slashes, unicode lookalikes, script tags, control characters) is now rejected with a clean `422` before it reaches the DB layer at all. Regression tests in `tests/test_api_freshness.py::test_inventory_lookup_rejects_ids_outside_known_format`.

### The order<->inventory stream join can't recognize a split/partial fulfillment

**Symptom:** Injected a test order (`quantity=10`) fulfilled via two separate sale-delta events (`-6`, `-4`, both within the join's 2-minute grace window, summing exactly to the order's quantity). The join still raised a false-positive `unfulfilled_order` anomaly for it.

**Cause:** `run_fulfillment_join_query` (`spark/inventory_pipeline.py`) matches an order to its fulfillment via exact equality - `orders.quantity == sales.sale_quantity` - on top of the warehouse/product/time-range conditions. A legitimately-fulfilled order whose fulfillment is split across multiple smaller delta events can never satisfy that equality (no single event equals the full order quantity), so it's indistinguishable from a genuinely unfulfilled order.

**Why this isn't a one-file fix:** the `warehouse.inventory.delta` event has no `order_id` field, so the join has no real foreign key linking a delta event back to the order it fulfills - it infers correspondence purely from warehouse + product + quantity + timing. Dropping the quantity-equality condition to tolerate splits would just trade this false-positive for false-negatives (ambiguously matching the wrong order's sale event whenever multiple orders for the same warehouse/product overlap in time). A correct fix needs an optional `order_id` field added to the delta schema (backward-compatible per the project's schema-evolution rule) and the producer populating it on fulfillment events, plus reworking the join to use it - a schema + producer + join-logic change, not a quick patch.

**Status: fixed (December 2026).** The delta schema now carries an optional `order_id` (backward-compatible Avro evolution, default `null`) and the join matches on it - see "Replaying real data exposed the join's quantity-matching heuristic" below. Original note: **documented, not fixed.** The live synthetic producer (`producers/order_producer.py`) always fulfills 1:1 in a single event and never splits fulfillment, so this is a latent design limitation rather than something currently producing false positives in the running system - it would only bite with a real-world WMS that splits fulfillment across multiple writes. Left as a known limitation rather than a schema change made without sign-off.

**Also verified correct in this pass:** the join's watermark/grace boundary is inclusive and handled correctly - a sale arriving at exactly `order_ts + 2 minutes` still matches; one arriving 10 seconds later is (correctly) flagged unfulfilled. A genuine quantity mismatch (warehouse fulfilled the wrong amount) is also correctly flagged.

### Airflow's tiering DAG silently duplicates cold-storage exports on any retry or concurrent run

**Symptom:** Bypassed Airflow's SequentialExecutor (which made true concurrency impossible to trigger through the scheduler itself) and called `tier_warm_to_cold`'s logic directly from two threads at once against the live DuckDB file and MinIO. Both runs independently exported and uploaded the *same* warm-tier rows to two different Parquet object keys - permanent, silent duplication in cold storage, confirmed by downloading both objects and finding identical row content.

**Cause:** `tier_warm_to_cold` (`airflow/dags/cleanup_dag.py`) generates a fresh random `uuid` for both the export filename and the S3 object key on every run, with no equivalent of the "INSERT ... ON CONFLICT" idempotency pattern used everywhere else in this codebase (`spark/utils.py`'s raw upsert, scenario 1). Since S3/MinIO has no native dedup, *any* re-run that still sees the same eligible rows - whether from true concurrency or just an ordinary Airflow retry after a transient failure that happened after the upload but before the final `DELETE` - re-exports and re-uploads them under a brand-new key. This is more likely to bite in production from a plain retry than from concurrency, given `default_args={"retries": 1}` is already configured and `SequentialExecutor` rules out true concurrent runs.

**Fix:** Added a small DuckDB claims table (`inventory_events_cold_export_claims`, `idempotency_key PRIMARY KEY`) and a "claim before export" step: each run inserts its own `run_id` against every eligible row via `INSERT ... ON CONFLICT DO NOTHING`, then re-reads back only the rows tagged with *its own* `run_id` to find out what it actually won - only those rows get exported, uploaded, and deleted. A losing run (or a no-op retry after the row was already exported) claims nothing and returns `0`. If the export/upload/delete fails after a successful claim, an `except` block releases that run's claims before re-raising, so a subsequent retry can claim and export the same rows cleanly instead of leaving them claimed-by-a-dead-run forever - verified live by forcing a simulated S3 outage mid-task and confirming a clean retry afterward exported exactly once.

**A DuckDB-specific gotcha hit while building the fix:** DuckDB's `RETURNING` clause combined with `ON CONFLICT DO NOTHING` returns *every* attempted row, not just the ones actually inserted - unlike psycopg2/Postgres, where `RETURNING` correctly reflects only the rows that survived the conflict check. Using `RETURNING` directly to determine "which rows did I just claim" would have silently reintroduced the same duplication bug. Confirmed with a minimal repro (`INSERT ... VALUES ('a'), ('b') ON CONFLICT DO NOTHING RETURNING k` after `'a'` already exists returns both `'a'` and `'b'`, even though only `'b'` was actually inserted). Worked around by tagging each row with a per-run `claimed_by` marker and re-querying by that marker instead of trusting `RETURNING`'s output.

**A second DuckDB-specific gotcha:** `COPY (...) TO ? (FORMAT PARQUET)` does not accept a parameterized destination path - only the query's `WHERE` clause supports `?` binding. The destination path has to be inlined into the SQL string directly (safe here since it's a `uuid` this code generates itself, never user input).

**Known, accepted, not fixed:** concurrent runs can still crash with `duckdb.duckdb.TransactionException: Catalog write-write conflict` on the `CREATE TABLE IF NOT EXISTS` calls in both tier tasks - DuckDB appears to take a brief catalog-level lock for this DDL statement even when the table already exists, and two connections hitting it simultaneously means one raises. This reproduces for `tier_hot_to_warm` too. It's a loud failure, not a silent one - Airflow's existing `retries=1` recovers automatically, and no data was lost or duplicated in any test run, including the losing thread (its earlier Postgres `SELECT`/DuckDB claim work was either never reached or is naturally re-driven by the retry). Given `docker-compose.yml` already documents `SequentialExecutor` as an intentional choice ("we need to demonstrate orchestration, not production task concurrency"), this narrower DDL-lock crash was left as a known characteristic rather than wrapping every `CREATE TABLE IF NOT EXISTS` call in this file in a swallow-and-retry.

## A single clock-skewed event silently poisons Spark's watermark for every warehouse/product

**Symptom:** Sent one event with `event_timestamp` six hours in the future into `warehouse.inventory.delta`, then five normal "now"-timestamped events for the same warehouse/product right after it. The 5-minute window's `inventory_window_aggregates` row never updated to reflect the 5 new events - it stayed frozen at whatever it was before the future event arrived. A control event for a *completely different, never-touched* warehouse/product sent afterward was also silently dropped (zero rows), proving the damage isn't scoped to the poisoned key.

**Cause:** Spark's watermark for a streaming query advances off the single maximum event-time it has ever observed across the *entire* stream, with no per-key isolation - `withWatermark("event_ts", "2 minutes")` in `run_window_aggregate_query` (`spark/inventory_pipeline.py`) doesn't know or care which row the high-water mark came from. One event six hours in the future instantly pushes the watermark six hours ahead. Every subsequent real-time event, for any warehouse or product, looks "late" relative to that bogus watermark - all of them - until real wall-clock time eventually catches up to where the watermark got pushed. Nothing in the pipeline ever raises an error or alert about this; the rows are simply never written. `inventory_current` (the raw upsert path, `run_raw_upsert_query`) has no watermark at all and was correctly unaffected the whole time - only watermark-gated analytics (window aggregation, and by the same mechanism the fulfillment join's sales-side matching) goes blind.

Separately verified as *not* a bug: very stale (2-years-old) `event_timestamp`s are correctly dropped from window aggregation by the same watermark mechanism - that's the intended "ignore data older than the lateness tolerance" behavior, not a malfunction. The freshness gate (`api/app.py`'s `_pipeline_freshness_seconds`) is keyed off `ingested_at`, not `event_timestamp`, so neither a future nor a stale `event_timestamp` affects it. Also checked and *not* reproduced: a hypothesis that the poisoned sales-side watermark would cause the fulfillment join to flag still-pending (genuinely-about-to-be-fulfilled) orders as unfulfilled prematurely - an order sent without its fulfillment yet was still correctly unflagged ~90 seconds later, under the normal 2-minute grace window, even with the watermark already poisoned.

**Fix:** Added a business-rule check to the validation layer - `validation/expectations.py`'s `InventoryEventValidator._future_skew_reason`, configured via `max_future_skew_minutes` in `validation_rules.yml` (default 5) - that rejects any event whose `event_timestamp` is further in the future than the configured tolerance, routing it to the DLQ with reason `event_timestamp_too_far_in_future` instead of ever letting it reach Spark. This is checked as a plain Python comparison rather than a Great Expectations expectation, because the bound is "now" - evaluated fresh on every batch - and GX expectations are configured once, statically, at suite-build time. Verified live: sending the same future-dated test event after deploying the fix produced `validator_events_dlq_total{reason="event_timestamp_too_far_in_future"} 1` and zero entries on the validated topic. Regression tests in `tests/test_validation.py::test_rejects_event_timestamp_too_far_in_the_future` and `test_accepts_event_timestamp_within_skew_tolerance` (a small amount of real clock drift between producers must still pass).

**Recovering the already-poisoned live system:** the validation fix only prevents *new* poisoning - it doesn't retroactively heal a watermark that Structured Streaming already advanced and checkpointed before the fix was deployed (watermark state is itself part of the checkpoint, so simply restarting the Spark driver process resumes from the same poisoned value). Recovered by stopping Spark (`SIGTERM`, graceful), deleting the two affected checkpoint directories (`/tmp/spark-checkpoints/window-aggregate` and `/fulfillment-join` - deliberately *not* `raw-upsert`, which was never affected and didn't need a full reprocess), and restarting so those two queries rebuilt their watermark from a clean slate. Confirmed healed by sending a fresh real-time event and seeing it land in the correct current-time window within seconds.

**Unrelated infrastructure issue hit during that recovery, also fixed:** after the checkpoint wipe, Spark's streaming queries intermittently hung indefinitely on startup - a thread dump (`kill -3` on the driver PID) showed the stream-execution thread blocked forever inside `KafkaOffsetReaderAdmin.listOffsets`'s `KafkaFutureImpl.get()`, i.e. Spark's Kafka-connector AdminClient never got a response to an offset-listing request, with no timeout and no error, just a silent permanent stall. Restarting the Redpanda broker didn't help - the hang reproduced fresh against a clean broker too, pointing to a connector/broker compatibility gap rather than accumulated session state. Worked around via `spark.sql.streaming.kafka.useDeprecatedOffsetFetching=true`, which switches the connector from the AdminClient-based offset reader (`KafkaOffsetReaderAdmin`) to the older consumer-based one (`KafkaOffsetReaderConsumer`) - confirmed via thread dump that the stream-execution threads moved from blocked-on-`KafkaFutureImpl.get()` to actively polling (`KafkaConsumer.position()`), and the job started producing batches normally afterward. Added permanently to the documented `spark-submit` command in the project guidelines, since this isn't specific to the checkpoint-wipe scenario - it would affect any cold start of these streaming queries against this Redpanda version.

## Real-data replay round (December 2026)

The synthetic dataset made the pipeline look worse than it was, and hid some of its real problems. Switching to a replay of a real retail trading day (UCI Online Retail II, see `scripts/prepare_real_data.py`) and checking every outcome against expectations written before the run (`scripts/generate_report.py`) surfaced the following.

### The stack didn't fit in Docker's memory on the target laptop

**Symptom:** runs stalled, WSL's swap sat at 100%, and even `docker ps` from WSL timed out (`UtilAcceptVsock: accept4 failed 110`).

**Cause:** the compose file was budgeted against "6 GB for containers", but on an 8 GB Windows laptop WSL 2 gives its VM only ~50% of RAM by default (3.5 GB here). Every service plus Airflow (~1 GB on its own) didn't fit, especially with another project's containers running at the same time.

**Fix:** Airflow moved behind a compose profile (`--profile tiering` / `run_pipeline.py --with-airflow`), since the streaming demo doesn't need it. The runner now reports Docker's actual memory before starting and explains the `.wslconfig` fix when it's short.

### Another project held port 8080, so `docker compose up` aborted

**Cause:** an unrelated Airflow stack with `restart: always` came back every time Docker Desktop started and kept host port 8080.

**Fix:** a pre-flight check in `scripts/run_pipeline.py` probes every published port and, if one is taken, names the container holding it and the command to stop it, before anything starts.

### The runner printed stale results as if they were the current run

**Symptom:** after "Pipeline is fresh", the anomalies table showed rows from earlier sessions (`anomalies_last_10min: 0`, yet a full table was printed).

**Cause:** the wait condition was "the API reports fresh data", which is true as soon as the *first* micro-batch lands. Results were then read while most of the run was still in flight, and unscoped queries picked up older rows.

**Fix:** every id in a run carries a per-run suffix, and the runner waits until *this run's* row count reaches the number the dataset manifest says to expect. By default each run also starts from a reset demo state, so the same input always produces the same report.

### Stock went negative, and reorder maths extrapolated from one day

**Symptom:** `quantity_on_hand = -960` and reorder quantities in the hundreds for products that had barely sold.

**Cause:** there was no opening stock. The stream only carries *changes*, so every sale took stock below zero, and repeat runs compounded it. Separately, daily demand was estimated from whatever was in the hot tier. For a wholesale catalogue, one customer buying 48 units once a month reads as "48 per day".

**Fix:** the standard "snapshot, then stream changes" bootstrap. The loader writes an opening-stock snapshot before replaying deltas. Demand now comes from a batch-computed `demand_baseline` table (real trailing 28-day demand), and the API reports which source it used (`demand_source`).

### Replaying real data exposed the join's quantity-matching heuristic

**Symptom:** with the synthetic data, only 14 of 24 deliberately unfulfilled orders were flagged. Real data has many same-product, same-quantity orders minutes apart, which makes this much worse.

**Cause:** the join paired orders with fulfilments by warehouse + product + quantity + time, so any fulfilment of an identical order could "satisfy" the wrong one.

**Fix:** an optional `order_id` was added to the delta schema (new field with a default, so it's backward compatible and the validator registers it as a new schema version at startup). The join now matches on it. This also fixes the split-fulfilment false positive above. The time-range condition stays, because Spark needs it to know when join state can be dropped.

### A replay can make Spark drop every fulfilment as "late"

**Cause:** Spark's global watermark is the minimum over the inputs *that have produced data so far*; an input with no data yet is ignored. A replay pushes four hours of orders into `order.placed` instantly, while their fulfilments reach the validated topic a few seconds later via the validator. If Spark's first micro-batch contains only orders, the watermark jumps four hours ahead, every fulfilment that follows is dropped as late, and almost every order gets flagged as unfulfilled.

**Fix:** for bounded replays, the runner waits for the validator to drain, then starts Spark, so its first micro-batch contains both streams. In live operation both topics advance together in real time, so this doesn't arise. It's still worth knowing before backfilling a stream-stream join.

### Validator log was unreadable

**Cause:** Great Expectations draws a progress bar on every validation run, and the validator validates a batch every few seconds. The log was thousands of `Calculating Metrics` redraws.

**Fix:** progress bars are disabled on the GX context, and the validator runs unbuffered (`python -u`), so its log shows real lines as they happen.

### No reconciliation check existed

**Fix:** `scripts/generate_report.py` recomputes every warehouse/product stock level offline (opening snapshot + every valid delta) and compares it with what the streaming job wrote. It also recomputes the volume-spike rule in batch and compares the result with Spark's windows. This closes the open follow-up from scenario 4b (a checkpoint/Postgres desync would now show up as a failed check).
