# Architecture

## Data flow

```
 sample_data/real/            validation/                 spark/                      postgres/            api/
 (UCI Online Retail II)

 load_real_data.py ──▶ warehouse.inventory.delta ──▶ validator_service.py
   │                     (Kafka topic)                1. Avro schema check
   │                                                  2. business rules (event_rules.py)
   │                                                  3. Redis idempotency key
   │                                                     │                │
   │                                              pass   ▼          fail  ▼
   │                          warehouse.inventory.delta.validated    warehouse.inventory.delta.dlq
   │                                                     │
   │                                                     ▼
   │                                     inventory_pipeline.py (Spark Structured Streaming)
   │                                       ├─ raw upsert ────────────────▶ inventory_events, inventory_current
   │                                       ├─ 5-min tumbling windows ────▶ inventory_window_aggregates
   │                                       │     └─ volume-spike rule ───▶ inventory_anomalies
   └──────────▶ order.placed ─────────────▶└─ order ↔ fulfilment join ──▶ inventory_anomalies (unfulfilled_order)
                                                                                 │
                                                                                 ▼
                                                                         app.py (FastAPI)
                                                                         freshness gate: 503 if data > 120 s old
```

Five containers: Redpanda, Redis, Spark, Postgres, API. The validator runs on the host.

## Each layer, and why it was chosen

1. **Ingestion: Redpanda.** It speaks the Kafka protocol, so the code and the partitioning story are standard Kafka. It needs no ZooKeeper and no separate JVM heap, which matters on an 8 GB laptop. It has two listeners: `redpanda:9092` for containers and `localhost:19092` for host processes. Kafka clients reconnect to whatever address the broker *advertises*, so one address can't serve both.

2. **Validation & dedup** ([validation/](../validation/)). Cheapest check first:
   - The Avro schema check catches missing fields and wrong types.
   - The business rules come next ([event_rules.py](../validation/event_rules.py), thresholds in [validation_rules.yml](../validation/validation_rules.yml)).
   - Last is the Redis idempotency check (`SET NX` on the event's idempotency key).

   Every failure goes to a dead-letter topic with a specific reason, and the validator never crashes on bad input. The schema registry is a small Redis-backed one that enforces backward compatibility. Confluent's would be a second JVM service.

3. **Stream processing: Spark Structured Streaming** ([spark/](../spark/)), in a Linux container. On Windows, PySpark needs `winutils.exe` for checkpoints, and containers are how Spark runs in production anyway. Three queries run concurrently:
   - **Raw upsert.** Current stock can't wait for a window to close.
   - **5-minute tumbling windows** with a 2-minute watermark, feeding a fixed-threshold volume-spike rule.
   - **A stream-stream join** between `order.placed` and fulfilment events, matched on `order_id`. An order with no fulfilment within 2 minutes is flagged.

4. **Storage: Postgres** ([postgres/schema.sql](../postgres/schema.sql)), the hot tier. Every write is an idempotent upsert. `demand_baseline` holds each product's real 28-day demand (batch-computed) for reorder maths.

5. **Serving: FastAPI** ([api/](../api/)). It exposes availability per warehouse and per product, plus reorder recommendations with a risk level. Every data endpoint checks pipeline freshness first and returns `503` rather than stale stock. Reorder maths is a textbook formula (reorder point = lead-time demand + safety stock), with no ML.

6. **Proof: the run report** ([scripts/generate_report.py](../scripts/generate_report.py)). `prepare_real_data.py` writes down the expected outcome of every real anomaly and injected fault *before* the run. The report reads actual results back from Postgres, the DLQ, validator metrics and the API, then compares the two. It also recomputes every stock level and every 5-minute window in batch, to cross-check the streaming results.

## Why partition by `warehouse_id`

Kafka keeps order only within a partition. Keying by `warehouse_id` keeps each warehouse's events in order, which per-warehouse stock updates and windows rely on, while different warehouses can be processed in parallel. Locally there's one broker, so each topic has one partition. In production you'd use about one partition per warehouse.

## Why 5-minute windows and a 2-minute watermark

Five minutes is long enough to hold enough events for a volume-spike threshold to mean something, and short enough to react quickly. The 2-minute watermark tolerates normal producer and network lateness without holding windows open forever. It matches the 2-minute freshness bar the API enforces.

## Why idempotency keys + Redis, not just Kafka's exactly-once

Kafka transactions cover retries *inside* Kafka, but the write to Postgres is a different system. Spark's `foreachBatch` is at-least-once. The chain is idempotent end to end because of two things together:
- the validator checks a Redis idempotency key before forwarding an event
- every Postgres write is an `ON CONFLICT` upsert keyed by the event id

The demo proves it: it re-sends 20 events, and none is counted twice.

## Why only one storage tier

The original design had three tiers: Postgres for 7 days, DuckDB for 30, and Parquet on S3 for a year or more, moved by a daily Airflow job. A one-day replay never produces data old enough to tier, so all of that sat unused. It was removed to keep the project focused (see [TROUBLESHOOTING.md](TROUBLESHOOTING.md), "Simplifying the project"). In production, a daily job would export rows older than 7 days to Parquet on S3 and delete them from Postgres. The idempotent-write pattern above is what makes such a job safe to retry.

## Memory

Measured during a run: Spark ~950 MB, Redpanda ~120 MB, Postgres ~50 MB, API ~45 MB, Redis ~15 MB. That's about 1.2 GB in total, well inside Docker's default ~3.5 GB on an 8 GB Windows laptop. Every container also has a hard memory cap in `docker-compose.yml`.
