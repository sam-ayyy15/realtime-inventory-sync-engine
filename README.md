# Real-Time Inventory Synchronization Engine

A real-time data pipeline that keeps e-commerce stock levels correct across warehouses. It replays a **real retailer's trading day** through Kafka, validation, Spark Streaming and Postgres, serves stock through an API, and **proves the results**: every expected outcome is written down before the run and checked afterwards.

```
Real orders → Kafka → Validator → Spark Streaming → Postgres → API → Report
```

**Run it:** `start.bat` (Windows) or `python scripts/run_pipeline.py`. It takes about 4 minutes and opens `reports/pipeline_report.html`. Setup: [HOW_TO_RUN.md](HOW_TO_RUN.md).

## The problem

If stock levels lag behind reality, customers buy items that are already gone (oversells) or can't buy items that are actually there. This pipeline applies every order and stock movement as it happens. It stops bad data before it can touch stock, and it refuses to serve stock figures that have gone stale.

## Key features

1. **It catches real bad data.** The source data contains a genuine 80,995-unit order typed in by mistake and cancelled 12 minutes later. The validator's quantity rule sends both events to the dead-letter queue, so stock is never touched.
2. **Nothing is counted twice.** 20 events are deliberately re-sent, like a producer retrying after a network blip. Redis idempotency keys drop all 20, and every Postgres write is an idempotent upsert.
3. **It notices orders that never ship.** A Spark stream-stream join matches each order to its fulfilment. 10 fulfilments are deliberately never sent, and one more is rejected as bad data. Spark flags exactly those 11 orders: none missed, no false alarms.
4. **It refuses to serve stale stock.** Every API call checks when data last arrived and returns `503` if that was over 2 minutes ago. Showing "in stock" from data that stopped updating is worse than showing an error.

## Architecture

```
 load_real_data.py ──▶ Kafka: warehouse.inventory.delta ──▶ Validator ──▶ Kafka: ...validated ──┐
        │                                                   1. Avro schema          │            │
        │                                                   2. business rules       ▼            │
        │                                                   3. Redis dedup       Kafka: ...dlq   │
        │                                                                                        ▼
        └────────────────▶ Kafka: order.placed ─────────────────────────────▶ Spark Structured Streaming
                                                                               • upsert current stock
                                                                               • 5-min windows → spike rule
                                                                               • order ↔ fulfilment join
                                                                                        │
                                                                                        ▼
                                                                         Postgres ──▶ FastAPI (freshness-gated)
```

Five containers: Redpanda (Kafka), Redis, Spark, Postgres, API. Every design choice and its tradeoff is explained in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): why partition by warehouse, why 5-minute windows, why idempotency keys on top of Kafka.

## Verified results

The numbers below are from real runs on an 8 GB Windows laptop. Repeated runs give identical numbers, because each run starts from a clean slate.

**Data:** one real trading day, 9 Dec 2011, from [Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) (UCI, CC BY 4.0). It has 1,618 order lines across 44 invoices and 1,081 products. No public dataset includes warehouse stock levels, so three things are modelled, and each is labelled in the data and in the report:
- opening stock, from each product's real 28-day demand
- the warehouse, from the customer's country
- the fulfilment delay

| Check | Expected | Actual |
|---|---|---|
| Valid events in Postgres, each exactly once | 1,612 | 1,612 |
| Duplicate redeliveries dropped | 20 | 20 |
| Dead-letter queue, by reason | 3 invalid JSON, 2 missing field, 2 quantity out of range, 2 unknown type, 2 future-dated, 1 zero quantity | identical |
| Real 80,995-unit error kept out of stock | 2 in DLQ, 0 in Postgres | 2 in DLQ, 0 in Postgres |
| Unfulfilled orders flagged by the stream join | 11 | 11, 0 missed, 0 false alarms |
| Volume spikes vs. the same rule recomputed in batch | WH-NORDIC / 16008 | WH-NORDIC / 16008 |
| Streaming stock vs. an independent batch recount | 1,192 positions | 1,192 of 1,192 match |
| Negative stock positions | 0 | 0 |
| API freshness gate | fresh | fresh |

There are 65 unit tests, and they need no infrastructure. CI runs them and `ruff` on every push.

## Failure testing

Failures were injected into the running system: duplicates, invalid messages, hard kills, a database restart, concurrent load, clock skew and malformed input. Details: [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md).

| Scenario | Problem found and fixed |
|---|---|
| Duplicate events | Current stock was double-counted, both across and within micro-batches |
| Garbage Kafka messages | One non-JSON message crashed the validator forever (a poison pill). Its missing `group_id` also replayed the whole topic on every restart |
| Hard-killing Spark mid-stream | Spark's checkpoint could move ahead of the Postgres write, silently losing data |
| Restarting Postgres under load | The Spark job died, and the API returned raw 500s. Added retry with backoff and a clean 503 |
| Concurrent API load | The connection pool wasn't thread-safe and exceeded its own limit |
| Negative `limit` parameter | Python slicing (`list[:-1]`) silently returned almost everything |
| Partial fulfilments | Matching orders by quantity gave false alarms. Fixed by adding `order_id` to the Avro schema as a backward-compatible field |
| One event dated 6 hours ahead | Pushed Spark's watermark forward and blinded anomaly detection for every warehouse. The validator now rejects it |
| Replaying a whole day at once | Spark dropped every fulfilment as "late". Fixed by starting Spark after validation has drained |

## Tech stack

| Layer | Technology |
|---|---|
| Ingestion | Redpanda (Kafka-compatible), kafka-python-ng |
| Validation & dedup | fastavro (Avro schemas), plain-Python rules, Redis |
| Stream processing | Apache Spark 3.5 Structured Streaming (PySpark) |
| Storage | PostgreSQL 15 |
| Serving | FastAPI |
| Testing & CI | pytest, fakeredis, ruff, GitHub Actions |
| Runtime | Docker Compose, Python 3.12 |

## Repository layout

```
scripts/run_pipeline.py      one command: start, replay, wait, check, report
scripts/prepare_real_data.py builds sample_data/real/ from the UCI source + the expected outcomes
scripts/load_real_data.py    replays the day into Kafka
scripts/generate_report.py   expected-vs-actual checks + the HTML report
validation/                  validator service: Avro schema, business rules, Redis idempotency
spark/                       the streaming job (3 queries) + the volume-spike rule
postgres/                    schema
api/                         FastAPI serving layer
avro/  kafka/                event schema, topic settings
tests/                       unit tests (no infrastructure needed)
docs/                        architecture decisions, troubleshooting log
```

## Possible extensions

- **Storage tiering.** A daily job would move rows older than 7 days from Postgres to Parquet on S3. A one-day demo never has data that old, so it isn't built here.
- **Monitoring.** The validator already exposes Prometheus-format `/metrics`. Next would be alerts on DLQ rate and freshness.
- **Scaling out.** One partition per warehouse, with several validator instances in one consumer group.

## Data credit

Chen, D. (2012). *Online Retail II* [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5CG6D. Licensed CC BY 4.0.
