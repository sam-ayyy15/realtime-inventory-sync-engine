<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/pipeline-dark.svg">
  <img src="docs/assets/pipeline-light.svg" width="100%" alt="Real orders flow through Kafka, a validator, Spark Streaming and Postgres to a FastAPI service; bad events go to a dead-letter queue">
</picture>

<br>

**A real-time data pipeline that keeps online-store stock levels correct across warehouses, and proves it.**

[![Tests](https://github.com/sam-ayyy15/realtime-inventory-sync-engine/actions/workflows/test.yml/badge.svg)](https://github.com/sam-ayyy15/realtime-inventory-sync-engine/actions/workflows/test.yml)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-Redpanda-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-3.5-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?style=flat-square&logo=redis&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?style=flat-square&logo=fastapi&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)

[How it works](#how-it-works) · [Results](#results) · [Quick start](#quick-start) · [Design decisions](docs/ARCHITECTURE.md) · [Troubleshooting](docs/TROUBLESHOOTING.md)

</div>

---

## The problem

When an online store's stock count falls behind reality, customers buy items that are already gone, or can't buy items that are on the shelf. Both cost money.

This project processes every order and stock movement **as it happens**, blocks bad data before it can change stock, and refuses to show stock figures that are out of date. It replays **one real trading day of a UK online retailer** through the pipeline and checks every result against outcomes written down before the run.

## Highlights

<table>
<tr>
<td width="50%" valign="top">

### 🛡️ Stops bad data
The source data contains a real 80,995-unit order typed in by mistake. The validator catches it, so stock is never touched. Every rejected event goes to a dead-letter queue with the reason.

</td>
<td width="50%" valign="top">

### 🔁 Never counts twice
20 events are deliberately sent twice, like a network retry. Redis idempotency keys and database upserts make sure each one is counted exactly once.

</td>
</tr>
<tr>
<td width="50%" valign="top">

### 📦 Finds orders that never ship
A Spark stream-to-stream join matches every order to its fulfilment. It flags all 11 orders that were never fulfilled, with no false alarms.

</td>
<td width="50%" valign="top">

### ⏱️ Never serves stale stock
The API checks how fresh the data is on every request. If nothing has arrived for 2 minutes, it returns `503` instead of a possibly wrong number.

</td>
</tr>
</table>

## How it works

```mermaid
flowchart LR
    A["Real orders<br/>UCI retail day"] --> K[("Kafka<br/>Redpanda")]
    K --> V{{"Validator<br/>schema · rules · dedup"}}
    R[("Redis<br/>dedup keys")] -.- V
    V -- valid --> S["Spark Streaming<br/>stock · windows · join"]
    V -- invalid --> D[("Dead-letter<br/>queue")]
    S --> P[("PostgreSQL")]
    P --> F["FastAPI<br/>503 if stale"]
```

1. **Ingest:** orders and stock movements are published to Kafka topics, keyed by warehouse, so each warehouse's events stay in order.
2. **Validate:** each event is checked against an Avro schema and business rules, and de-duplicated with Redis. Anything invalid goes to the dead-letter queue.
3. **Process:** Spark Structured Streaming updates current stock, counts sales in 5-minute windows to spot unusual spikes, and joins orders with their fulfilments.
4. **Store:** results are written to PostgreSQL with idempotent upserts, so a retry can never double-count.
5. **Serve:** FastAPI returns stock levels and reorder suggestions, but only while the data is fresh.

Why Kafka partitions by warehouse, why 5-minute windows, why idempotency keys: each choice and its trade-off is explained in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Results

Each run generates a self-contained HTML report that compares every **expected** outcome with what the running system **actually** did:

<p align="center">
  <img src="docs/assets/run-report.png" width="90%" alt="Run report: all 10 correctness checks passed, with headline numbers and the data flow">
</p>

| Check | Expected | Actual |
|---|:---:|:---:|
| Valid events stored, each exactly once | 1,612 | ✅ 1,612 |
| Duplicate events dropped | 20 | ✅ 20 |
| Bad events sent to the dead-letter queue | 12 | ✅ 12 |
| Real 80,995-unit mistake kept out of stock | 0 in stock | ✅ 0 in stock |
| Unfulfilled orders flagged | 11 | ✅ 11, no false alarms |
| Streaming stock matches a batch recount | 1,192 | ✅ 1,192 of 1,192 |
| Warehouses with negative stock | 0 | ✅ 0 |

Every run starts from a clean slate, so the numbers are the same each time. 65 unit tests run in CI on every push.

<details>
<summary><b>About the data</b></summary>
<br>

One real trading day (9 Dec 2011) from [Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) (UCI, CC BY 4.0): 1,618 order lines, 44 invoices and 1,081 products. No public dataset includes warehouse stock levels, so three things are modelled and clearly labelled:

- **Opening stock:** based on each product's real 28-day demand.
- **Warehouse:** derived from the customer's country.
- **Fulfilment delay:** 10 to 90 seconds after each order.

On top of the real data, 30 faulty events are injected on purpose: 20 duplicates and 10 broken events (bad JSON, missing fields, a zero quantity, unknown event types, future timestamps). 10 fulfilments are also held back, to test the unfulfilled-order check.

</details>

## Quick start

You need **Docker Desktop** and **Python 3.10+**. The whole stack uses about 1.2 GB of memory, so an 8 GB laptop is enough.

```bash
git clone https://github.com/sam-ayyy15/realtime-inventory-sync-engine.git
cd realtime-inventory-sync-engine

python -m venv .venv
.venv\Scripts\activate      # macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt

python scripts/run_pipeline.py
```

On Windows, `start.bat` does all of this in one double-click.

In about 4 minutes, it starts the 5 containers, replays the trading day, runs every check and opens the report. Then explore:

| Open | Where |
|---|---|
| 📊 Run report | `reports/pipeline_report.html` |
| 📘 API docs | http://localhost:8001/docs |
| 📈 Validator metrics | http://localhost:8000/metrics |

Stop everything with `python scripts/run_pipeline.py --down`. Step-by-step setup is in [HOW_TO_RUN.md](HOW_TO_RUN.md).

## Tested by breaking it

Failures were injected into the running system on purpose. Each one exposed a real bug that is now fixed:

| What was tried | What broke | Fix |
|---|---|---|
| Sending the same event twice | Stock was counted twice | De-duplicate inside each batch, too |
| One non-JSON message | The validator crashed on every restart | Decode safely, send to the dead-letter queue |
| Restarting Postgres under load | The Spark job died | Retry with exponential backoff |
| `kill -9` on Spark mid-stream | Events were silently lost | Idempotent replay + a reconciliation check |
| One event dated 6 hours ahead | Spark's windows ignored all new data | Reject future timestamps in the validator |

<details>
<summary><b>More failure tests</b></summary>
<br>

| What was tried | What broke | Fix |
|---|---|---|
| 25 concurrent API requests | The connection pool went over its limit | Thread-safe pool, `503` when full |
| `?limit=-1` | Returned almost every row | Validate input, `422` on bad values |
| An order shipped in two parts | Reported as unfulfilled | Match on `order_id` (a backward-compatible schema change) |
| Replaying a full day at once | Fulfilments were dropped as late | Start Spark after validation catches up |

Root causes and details for each are in [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md).

</details>

## Tech stack

| Layer | Tool | Why |
|---|---|---|
| Messaging | Redpanda (Kafka API) | Standard Kafka, lighter on a laptop |
| Validation | fastavro, Python rules | Clear, testable rules with a reason for every rejection |
| De-duplication | Redis | Fast "seen this event before?" check |
| Stream processing | Spark Structured Streaming | Windows, watermarks and stream joins built in |
| Storage | PostgreSQL 15 | Upserts make every write safe to retry |
| API | FastAPI | Typed endpoints and automatic docs |
| Quality | pytest, ruff, GitHub Actions | Tests and lint on every push |

<details>
<summary><b>Project structure</b></summary>
<br>

```
├── scripts/       run the demo, prepare and replay the data, build the report
├── validation/    validator: Avro schema, business rules, Redis de-duplication
├── spark/         streaming job: stock updates, 5-minute windows, order join
├── api/           FastAPI service with the freshness check
├── postgres/      database schema
├── avro/ kafka/   event schema and topic settings
├── sample_data/   the prepared real-data slice + expected outcomes
├── tests/         unit tests (no running services needed)
└── docs/          design decisions and troubleshooting
```

</details>

## What's next

- **Storage tiering:** move data older than 7 days from Postgres to Parquet files on S3.
- **Alerting:** alert on dead-letter queue growth and stale data, using the existing `/metrics` endpoint.
- **Scaling out:** one Kafka partition per warehouse, with several validators sharing the load.

---

<div align="center">
<sub>Data: Chen, D. (2012). <i>Online Retail II</i>. UCI Machine Learning Repository. <a href="https://doi.org/10.24432/C5CG6D">doi:10.24432/C5CG6D</a> (CC BY 4.0)</sub>
</div>
