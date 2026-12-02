# Real-Time Inventory Synchronization Engine

A production-style, real-time data engineering pipeline that keeps e-commerce inventory in sync across multiple warehouses. Built as a portfolio project to demonstrate core data engineering skills at Indian-MNC interview scale (Flipkart, Amazon, Paytm, Zomato).

**See it run:** `python scripts/run_pipeline.py` (or `start.bat`) replays a **real retailer's trading day** (UCI Online Retail II, 9 Dec 2011: 1,618 order lines, 1,081 products) through the live pipeline. It then checks every outcome against expectations written before the run, and opens a self-contained HTML report (`reports/pipeline_report.html`). Setup details: **[HOW_TO_RUN.md](HOW_TO_RUN.md)**.

## Problem statement

Without real-time inventory sync, customers see stock levels that are wrong by the time they checkout — a documented 5-10% daily revenue leak at e-commerce scale. This pipeline ingests warehouse and order events as they happen, targets 50K+ events/second of throughput headroom, and serves inventory state to downstream consumers with sub-2-second freshness — backed by a hard freshness gate at the serving layer, not just a dashboard someone might forget to check.

## Architecture

```
┌──────────────┐     ┌──────────────┐
│  warehouse_   │     │  order_       │
│  producer.py  │     │  producer.py  │
└──────┬───────┘     └──────┬───────┘
       │ warehouse.inventory.delta   │ order.placed
       ▼                              │
┌─────────────────────────────┐       │
│  validator_service.py        │       │
│  (validation/)                │       │
│  1. Avro schema check         │       │
│  2. Great Expectations rules  │       │
│  3. Redis idempotency check   │       │
└───────┬───────────────┬───────┘       │
        │ pass          │ fail          │
        ▼               ▼               │
 warehouse.inventory   warehouse.       │
 .delta.validated      inventory        │
        │              .delta.dlq       │
        ▼                               │
┌────────────────────────────────────────────────────┐
│  inventory_pipeline.py (Spark Structured Streaming) │
│  ┌────────────────┐ ┌────────────────┐ ┌──────────┐ │
│  │ raw upsert      │ │ 5-min tumbling  │ │ stream   │ │
│  │ (no watermark)  │ │ window + 2-min  │ │ join:    │ │
│  │                 │ │ watermark       │ │ order vs │ │
│  │                 │ │                 │ │ sale ◄───┼─┘
│  └───────┬─────────┘ └───────┬─────────┘ └────┬─────┘
│          ▼                   ▼                 ▼     │
│  inventory_events,    inventory_window_  inventory_   │
│  inventory_current    aggregates         anomalies     │
│                              │                 ▲       │
│                              └─ rule-based ─────┘       │
│                                 anomaly detection        │
└────────────────────────────────────────────────────┘
        │ (hot tier, Postgres, 7 days)
        ▼
┌────────────────────────────────────────────────┐
│  airflow/dags/cleanup_dag.py (daily)            │
│  Postgres (hot) ──▶ DuckDB (warm, 30d) ──▶ MinIO │
│                                  Parquet (cold, 1y+)│
└────────────────────────────────────────────────┘
        │
        ▼
┌─────────────────────────────┐      ┌──────────────────────────┐
│  api/app.py (FastAPI)        │      │  monitoring/ (Prometheus  │
│  - inventory availability    │      │  + Grafana)               │
│  - stockout prediction       │      │  - validator metrics      │
│  - reorder recommendations   │      │  - Redpanda native metrics│
│  - freshness-gated (<120s)   │      │  - postgres-exporter       │
└─────────────────────────────┘      └──────────────────────────┘
```

Full data-flow diagram, every architectural decision and why (Redpanda vs. Kafka, Spark in a container, three storage tiers, idempotency design, partitioning strategy) is written up in **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)**.

## Tech stack

| Layer | Technology | Version |
|---|---|---|
| Ingestion | Redpanda (Kafka wire-protocol compatible) | v23.3.11 |
| Validation & dedup | Great Expectations, fastavro, Redis | 1.18.1 / 1.9.4 / Redis 7-alpine |
| Stream processing | Apache Spark Structured Streaming (PySpark) | 3.5.7 |
| Hot storage | PostgreSQL | 15-alpine |
| Warm storage | DuckDB | 1.0.0 |
| Cold storage | MinIO (S3-compatible) | RELEASE.2024-06-13 |
| Dedup cache | Redis | 7-alpine |
| Orchestration | Apache Airflow (standalone, SequentialExecutor) | 2.9.3 |
| Serving API | FastAPI + Uvicorn | 0.111.0 |
| Monitoring | Prometheus + Grafana | v2.53.0 / 11.1.0 |
| Lineage/marts | dbt-core + dbt-postgres | 1.8.7 / 1.8.2 |
| Containers | Docker + Docker Compose | — |
| Language | Python | 3.10+ (developed/tested on 3.12) |
| Testing/linting | pytest, ruff | 8.1.1 / 0.4.4 |

Exact pinned versions: [requirements.txt](requirements.txt), [api/requirements.txt](api/requirements.txt), [docker-compose.yml](docker-compose.yml).

## Key design decisions

- **Idempotency end-to-end, not just at one layer.** Every event carries an idempotency key. The validator checks it against Redis before forwarding; every downstream write (Postgres, DuckDB, MinIO) is an `ON CONFLICT`-safe upsert or a claim-before-export pattern. This survives Kafka retransmits, Spark's at-least-once `foreachBatch`, and Airflow task retries without double-counting — verified directly by the adversarial QA pass below.
- **Three storage tiers, not one.** Hot (Postgres, 7 days, indexed for point lookups) → warm (DuckDB, 30 days, columnar for analytics) → cold (MinIO/Parquet, 1+ years, cheap and durable). Tiering is a daily idempotent Airflow job, not a one-time migration.
- **A hard freshness gate, not just a dashboard.** Every API endpoint checks `max(ingested_at)` across the hot tier before answering and returns `503` rather than silently serving stale numbers — the same signal a Prometheus alert (`PipelineFreshnessStale`) also watches.
- **Rule-based anomaly detection only — no ML.** This is a data engineering portfolio project, not a data science one (see the project's "What NOT to Do"). Volume-spike and unfulfilled-order detection are explainable, fixed-threshold rules, deliberately chosen so every decision is defensible in an interview.
- **Hardware-aware throughout.** Every service has a memory cap chosen to run comfortably inside a 6GB container budget on an 8GB dev laptop (Redpanda instead of Kafka+ZooKeeper, a hand-rolled Redis-backed schema registry instead of Confluent's, Spark in a single Linux container, Airflow `standalone` instead of the full webserver/scheduler/Celery stack). Full reasoning in `docs/ARCHITECTURE.md`.

## Repository layout

```
producers/        synthetic warehouse/order event generators (unbounded live stream)
scripts/           run_pipeline.py (one-click demo), prepare_real_data.py / load_real_data.py (real-data replay),
                   generate_report.py (expected-vs-actual checks + HTML report), synthetic generator/loader
sample_data/real/  the prepared real-data slice + manifest.json of expected outcomes (CC BY 4.0)
sample_data/       the older synthetic dataset (JSON Lines)
reports/           the generated HTML run report
validation/        Avro schema check, Great Expectations rules, Redis idempotency, the validator service
spark/             the 3-query Structured Streaming job + rule-based anomaly detection
postgres/          hot-tier schema
duckdb/            warm-tier analytics queries
airflow/dags/      daily hot → warm → cold tiering DAG
api/               FastAPI serving layer
monitoring/        Prometheus alert rules + Grafana dashboard/provisioning
dbt/               staging + mart models over the hot tier
tests/             61 unit/integration tests (pure-function, infra-independent)
docs/              architecture rationale, troubleshooting log, adversarial QA log
```

## Verified outcomes

These aren't aspirational numbers. They're what this repository produces when run on an 8 GB Windows laptop (Docker with 3.5 GB of RAM), reproduced across consecutive runs with identical results.

### Real-data run (`python scripts/run_pipeline.py`)

**Data.** The source is one real trading day: 9 Dec 2011 from [Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) (UCI, CC BY 4.0). It contains:

- 1,618 order lines across 44 invoices, covering 1,081 products
- real cancellations
- 1,006 guest lines with no customer id
- one genuine 80,995-unit data-entry error

No public dataset publishes stock levels, so some fields are modelled. Opening stock comes from each product's real 28-day demand, and the warehouse is routed by customer country. A small labelled set of faults is injected on top. Everything modelled or injected is listed in `sample_data/real/manifest.json` and in the report.

**Results.** Expected values were written down when the dataset was prepared. Actual values were read back from Postgres, the DLQ topic, validator metrics and the API.

| Check | Expected | Actual |
|---|---|---|
| Valid events in the hot tier, each exactly once | 1,612 | 1,612 (max 1 copy per key) |
| Duplicate redeliveries dropped by idempotency | 20 | 20 |
| Dead-letter queue, by reason | 5 rule failures, 3 invalid JSON, 2 schema, 2 future-dated | identical |
| Real 80,995-unit error (order + cancellation) kept out of stock | 2 in DLQ, 0 in hot tier | 2 in DLQ, 0 in hot tier |
| Unfulfilled orders found by the stream join | 11 | 11 flagged, 0 missed, 0 false alarms |
| Volume spikes vs. batch recomputation of the same rule | WH-NORDIC / 16008 | WH-NORDIC / 16008 |
| Streaming stock vs. independent batch recount | 1,192 positions | 1,192 of 1,192 match |
| Negative stock positions | 0 | 0 |
| API freshness gate at report time | fresh | fresh (13 s) |

Before this change, the synthetic run flagged only 14 of 24 unfulfilled orders and showed stock at −960. The causes were a quantity-matching join, no opening stock, and results read before the run had finished. All of these are written up in `docs/TROUBLESHOOTING.md` under "Real-data replay round".

### Test suite

```
pytest tests/ -v
61 passed
```

All tests are infra-independent (pure functions, `fakeredis`, or `TestClient` calls that never reach a live DB) and run in CI on every push (`.github/workflows/test.yml`). They cover:

- validation rules: schema, business rules, clock-skew rejection
- idempotency and dedup logic
- Spark's delta-aggregation maths
- the Postgres connection pool's failure handling
- the API's input validation and demand-baseline rule

### Adversarial QA pass

Beyond unit tests, this pipeline went through a deliberate 10-scenario failure-injection pass against the **live, running system** (duplicate events, malformed data, hard kills, container restarts, concurrency races, clock skew, SQL/path injection attempts) — the kind of testing that surfaces bugs unit tests structurally can't reach. Full write-up with root causes and fixes: **[docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md)**; scenario-by-scenario status: **[docs/QA_SCENARIOS_PROGRESS.md](docs/QA_SCENARIOS_PROGRESS.md)**.

| # | Scenario | Outcome |
|---|---|---|
| 1 | Duplicate/replay event idempotency | Found & fixed `inventory_current` double-counting (cross-batch *and* within-batch) |
| 2 | Malformed/garbage Kafka payloads | Found & fixed a poison-pill crash and a missing-`group_id` full-topic-replay bug |
| 3 | Burst traffic / volume spike | No bugs — lag drained cleanly, anomaly detection fired correctly |
| 4a/4b | SIGKILL validator / Spark mid-stream | Found & fixed a **silent permanent data-loss** bug: Spark's checkpoint can desync from the actual Postgres write under a hard kill |
| 4c | Postgres container restart under load | Found & fixed: Spark's driver died entirely (no retry), API returned a raw `500` — added retry-with-backoff and a clean `503` |
| 5 | Extreme/edge numeric values via API | Found & fixed a negative-`limit` bug (`list[:-1]` Python slice semantics) silently returning almost the entire result set |
| 6 | SQL injection / path injection | SQL injection was never exploitable (parameterized queries) — found & fixed a NUL-byte unhandled `500` |
| 7 | Concurrent API load (connection pool) | Found & fixed: the connection pool wasn't thread-safe and silently exceeded its own configured limit |
| 8 | Stream-join boundary cases | Found split/partial fulfillment false positives; **fixed later** by adding an optional `order_id` to the Avro schema (backward-compatible evolution) and joining on it |
| 9 | Airflow tiering race condition | Found & fixed **silent cold-storage data duplication** on concurrent runs or ordinary retries |
| 10 | Clock skew (future-dated events) | Found & fixed: a single future-dated event silently poisoned Spark's watermark, blinding anomaly detection for *every* warehouse/product until real time caught up |

This is the kind of detail an interviewer asking "how did you find that" gets a real, specific answer to — not a hypothetical.

## Data quality gates

Per `validation/validation_rules.yml`, no event reaches the validated topic unless it passes:

- All required fields present (`event_id`, `idempotency_key`, `warehouse_id`, `product_id`, `delta_quantity`, `event_type`, `event_timestamp`)
- `event_type` in `{restock, sale, adjustment, return}`
- `delta_quantity` within `[-1000, 1000]` and nonzero
- `event_timestamp` no more than 5 minutes in the future (the scenario-10 fix above)
- The batch's overall completeness ratio ≥ 95%

Anything that fails goes to `warehouse.inventory.delta.dlq` with a reason, never crashes the validator.

## License

Portfolio project — no license file; treat as all-rights-reserved unless told otherwise by the repository owner.
