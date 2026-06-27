# Architecture

## Data flow

```
producers/                validation/                  spark/                      postgres / duckdb / minio        api/
warehouse_producer.py  ─┐                                                          ┌─ inventory_events (hot)
order_producer.py      ─┼─▶ warehouse.inventory.delta ─▶ validator_service.py ─┬──▶ │  warehouse.inventory.delta.validated
                         │   (Redpanda topic)              schema + GE +       │    │
                         │                                 idempotency check  │    │  ──▶ inventory_pipeline.py (Spark)
                         │                                       │            │    │        │  raw upsert ────────────▶ inventory_events,
                         │                                       ▼            │    │        │                          inventory_current
                         │                            warehouse.inventory     │    │        │  5-min tumbling window ─▶ inventory_window_aggregates
                         │                            .delta.dlq (failures)   │    │        │       │
                         └─ order.placed ─────────────────────────────────────┘    │        │       ▼ rule-based anomaly detection
                                                                                    │        │  stream join (order vs sale event) ─▶ inventory_anomalies
                                                                                    │        │
                                                                              airflow/dags/cleanup_dag.py (daily)
                                                                                    │  hot (Postgres, 7d) ──▶ warm (DuckDB, 30d) ──▶ cold (MinIO Parquet, 1y+)
                                                                                    │
                                                                              api/app.py (FastAPI) reads inventory_current / inventory_events / inventory_anomalies
                                                                                    │  gated by pipeline-wide freshness (max(ingested_at), <120s)

monitoring/ (Prometheus + Grafana) scrapes: validator metrics, Redpanda's native metrics, postgres-exporter (custom freshness/anomaly queries), the API's own request metrics.
dbt/ (sources + 2 marts + schema tests) runs against Postgres directly, for lineage/quality documentation on top of the hot tier.
```

## The six layers, and why each piece was chosen

1. **Ingestion** - Redpanda instead of Apache Kafka. Same wire protocol (so the producer/consumer code and the "why partition by warehouse_id" interview answer don't change), but no ZooKeeper process and no separate JVM heap - meaningful on an 8GB dev laptop. Two Kafka listeners are configured (`internal` on `redpanda:9092` for containers, `external` on `localhost:19092` for host processes) because Kafka clients reconnect to whatever address the broker *advertises*, not the address they originally dialed.

2. **Validation & Dedup** ([validation/](../validation/)) - a hand-rolled, Redis-backed Avro schema registry (register/fetch-by-id/backward-compatibility-check) instead of Confluent Schema Registry, again to avoid a second JVM service. The validator checks each event's shape against the registered schema (via `fastavro.validate`), runs Great Expectations business rules on the surviving batch, then checks Redis for the idempotency key before forwarding. Anything that fails goes to a DLQ topic with a reason instead of crashing the service.

3. **Stream Processing** ([spark/](../spark/)) - Spark Structured Streaming, running in a Linux container rather than natively on Windows. PySpark needs `winutils.exe`/`hadoop.dll` to manage local checkpoint directories on Windows, which it doesn't ship; running it in a container sidesteps that entirely and matches how Spark actually runs in production (containers/K8s/EMR) anyway. Three concurrent queries share the same two topics: a non-windowed raw upsert (current stock can't wait for a window to close), a 5-minute tumbling-window aggregate feeding rule-based anomaly detection, and a stream-stream join between `order.placed` and the "sale" delta events that should follow each order.

4. **Multi-Tier Storage** ([postgres/](../postgres/), [duckdb/](../duckdb/), [airflow/](../airflow/)) - hot tier in Postgres (7 days, indexed for point lookups), warm tier in DuckDB (30 days, columnar, good for analytics_queries.sql), cold tier as Parquet in MinIO (S3-compatible, stands in for real S3 with no cloud cost). `airflow/dags/cleanup_dag.py` runs daily, tiering hot→warm→cold with idempotent, `ON CONFLICT`-safe writes at each hop. Airflow itself runs as a single `airflow standalone` container (SQLite metadata, SequentialExecutor) rather than the full webserver+scheduler+triggerer+Postgres+Redis stack - that's the right tradeoff for demonstrating orchestration, not production task concurrency, on this hardware budget.

5. **Quality & Monitoring** ([monitoring/](../monitoring/), [dbt/](../dbt/)) - Great Expectations gates events before they're considered "validated" (layer 2); Prometheus + Grafana monitor the running system (throughput, DLQ rate, pipeline freshness, anomaly rate, Postgres connections) via custom metrics in the validator, Redpanda's own native `/metrics` endpoint, and postgres-exporter custom queries. dbt runs directly against Postgres from the host (no extra container needed) for a lineage graph and schema tests over the hot tier.

6. **Serving** ([api/](../api/)) - FastAPI, also containerized. Every data-serving endpoint checks pipeline-wide freshness (`max(ingested_at)` across `inventory_events`, not any single row's `last_updated`) before answering, and returns `503` rather than silently serving stale numbers - the same signal the `PipelineFreshnessStale` Prometheus alert watches, enforced as a hard gate here instead of just a page. Stockout prediction and reorder recommendations are both plain rule-based math (trailing-average consumption rate, linear extrapolation, classic reorder-point formula) - this is a data engineering portfolio project, not a data science one, so there are deliberately no ML models anywhere in the pipeline.

## Hardware-driven decisions, summarized

| Decision | Why |
|---|---|
| Redpanda instead of Kafka | No ZooKeeper/JVM heap |
| Hand-rolled Redis-backed schema registry | No second JVM service |
| Spark in a Linux container | Avoids Windows winutils requirement entirely |
| Airflow `standalone` (SQLite, SequentialExecutor) | Avoids a second Postgres + Redis + 3 extra services |
| Redpanda's native metrics endpoint | No separate Kafka exporter |
| dbt run from host venv, not a container | Postgres is already reachable on `localhost:5432`; no value in a 6th Python runtime |

All container memory limits are caps, not reservations - actual usage across all 11 containers (Redpanda, Postgres, Redis, Spark, MinIO, Airflow, Prometheus, Grafana, postgres-exporter, API) measured well under the 6GB budget with everything running simultaneously (see docs/TROUBLESHOOTING.md history for measured numbers at each phase).

## Why partition by `warehouse_id`

Keeps all events for one warehouse in order on a single Kafka partition, which the Spark job's per-warehouse windowed aggregates and the order/inventory stream join both rely on (a stream-stream join needs both sides' relevant rows to actually arrive in a deterministic, joinable order within the watermark window). Different warehouses parallelize across partitions/consumers.

## Why 5-minute tumbling windows with a 2-minute watermark

5 minutes balances anomaly-detection responsiveness against having enough events per window to make a volume-spike threshold meaningful at this data volume. The 2-minute watermark allows for modest network/producer lateness without holding the window open indefinitely - matches the project's "freshness < 2min" quality bar, so a window closes right around the same staleness threshold the serving layer (layer 6) and the Prometheus alert (layer 5) are also watching.

## Why three storage tiers

Point lookups on recent data ("is this SKU in stock right now") need an index and low latency - Postgres. Analytical queries over weeks of history ("daily movement per warehouse") don't need an index on every column and benefit from columnar scan performance - DuckDB. Year-plus retention for compliance/audit doesn't need to be queried often or quickly - cheap, durable object storage as Parquet. Tiering keeps the hot tier small (fast, cheap to back up) without throwing away history.

## Why idempotency keys + Redis, not just Kafka's exactly-once semantics

Kafka transactions cover producer retries within Kafka, but the actual *write* (to Postgres, to DuckDB) is a separate system with its own retry semantics (Spark's `foreachBatch` is at-least-once). An idempotency key checked against Redis before the validator forwards an event, plus `ON CONFLICT DO NOTHING`/`DO UPDATE` upserts at every downstream write, makes the whole chain idempotent end-to-end regardless of which stage retries.
