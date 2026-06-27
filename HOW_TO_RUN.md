# How to Run This Project

A complete, from-scratch setup guide — including a ready-made synthetic dataset so you can see the whole pipeline work without writing a single producer yourself.

For *why* things are built this way, see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). For a tour of real bugs found while building and stress-testing this, see [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md).

## 1. Prerequisites

- **Docker Desktop**, running, with at least **6GB of RAM** allocated to it (every container has a memory cap chosen to fit an 8GB dev laptop — see `docker-compose.yml`'s `deploy.resources.limits`).
- **Python 3.10+** (developed and tested on 3.12).
- **Git**.
- These ports free on your host: `5432` (Postgres), `6379` (Redis), `8000` (validator metrics), `8001` (API), `8080` (Airflow), `9000`/`9001` (MinIO), `9090` (Prometheus), `3000` (Grafana), `9187` (postgres-exporter), `19092` (Redpanda).

On Windows specifically: run `spark-submit` (step 5) via `docker exec` into the `spark` container, never directly on the host — PySpark needs `winutils.exe`/`hadoop.dll` for local checkpointing that it doesn't ship on Windows. The Linux container sidesteps this entirely (see `docs/TROUBLESHOOTING.md`).

## 2. Clone and configure

```bash
git clone <this-repo-url>
cd <repo-directory>
cp .env.example .env
```

The defaults in `.env.example` already match `docker-compose.yml`'s defaults, so you don't need to edit anything to run locally.

## 3. Install host-side Python dependencies

The validator and the test suite run as host processes (not containerized), so you need a local environment:

```bash
python -m venv .venv
# Windows:
.venv\Scripts\activate
# macOS/Linux:
source .venv/bin/activate

pip install -r requirements.txt
```

## 4. Start the containerized services

```bash
docker compose up -d
```

This brings up 10 containers: Redpanda, Postgres, Redis, Spark (idle, waiting for you to submit a job — see step 5), MinIO, Airflow, the API, postgres-exporter, Prometheus, and Grafana.

Wait for everything to report healthy:

```bash
docker compose ps
```

Postgres, Redis, Redpanda, and MinIO have healthchecks and typically settle within 10-20 seconds. Airflow's first boot can take a minute or two while it initializes its metadata DB.

## 5. Start the two host-side pipeline processes

These two processes do the actual stream processing and aren't containerized (running them as host processes was a deliberate Windows-compatibility choice — see `docs/ARCHITECTURE.md`).

**Validator** (schema check → Great Expectations rules → Redis idempotency check; metrics on `:8000`):

```bash
python -m validation.validator_service
```

Leave this running in its own terminal (or background it). It should print `validator listening on warehouse.inventory.delta, ...` and stay running.

**Spark Structured Streaming job** (the 3-query pipeline: raw upsert, windowed aggregation, fulfillment join), run *inside* the `spark` container:

```bash
docker exec -d inventory-spark bash -c "cd /opt/inventory-pipeline && /opt/spark/bin/spark-submit \
  --master local[2] \
  --conf spark.driver.memory=1g \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.sql.streaming.kafka.useDeprecatedOffsetFetching=true \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7,org.postgresql:postgresql:42.7.3 \
  spark/inventory_pipeline.py"
```

The `useDeprecatedOffsetFetching=true` flag isn't optional — without it, Spark's Kafka AdminClient can hang indefinitely on startup against Redpanda (a real issue hit and fixed during this project's QA pass; see `docs/TROUBLESHOOTING.md`).

First startup downloads the Kafka/Postgres connector jars (cached afterward in the `spark-ivy-cache` volume) and can take 30-60 seconds. You can tail its progress with:

```bash
docker exec inventory-spark bash -c "ps aux | grep SparkSubmit"
```

## 6. Load the synthetic dataset

This repo ships two different ways to get data flowing, for two different purposes:

- **`sample_data/`** — a **fixed, reproducible** dataset (566 warehouse events + 150 orders), already generated and committed. Load it once for a quick, deterministic demo with known, verifiable outcomes.
- **`producers/`** — generate an **unbounded random live stream forever**, for sustained-load or long-running testing.

For your first run, use the sample dataset:

```bash
python scripts/load_sample_data.py
```

This publishes the dataset to Redpanda with all timestamps shifted so the most recent event lands at "now" (preserving relative spacing exactly) — safe to re-run any time; every event gets fresh IDs on each run so re-loading never double-counts.

**What's deliberately built into this dataset** (see `scripts/generate_sample_data.py`):
- 150 orders, of which ~85% get a matching fulfillment event within the join's grace window, and the rest are deliberately left unfulfilled.
- A deliberate volume spike: 40 "sale" events for `WH-002` / `SKU-00099` in a single window, well over the anomaly-detection thresholds.
- 400 background warehouse events (restock/sale/adjustment/return) spread across 5 warehouses and 200 products.

If you'd rather generate a fresh variant of this dataset (e.g. after editing `scripts/generate_sample_data.py`):

```bash
python scripts/generate_sample_data.py   # rewrites sample_data/*.jsonl, fixed random seed
python scripts/load_sample_data.py
```

For continuous live traffic instead (e.g. to watch Grafana dashboards move in real time, or stress-test):

```bash
python producers/warehouse_producer.py
python producers/order_producer.py   # in a separate terminal
```

Both run forever until you `Ctrl+C` them.

## 7. Verify it's working

Give it 15-30 seconds after loading data, then check:

**Pipeline freshness and anomaly count:**
```bash
curl http://localhost:8001/quality/status
```
Expect `{"pipeline_freshness_seconds": <small number>, "is_fresh": true, "anomalies_last_10min": <some number>}`.

**Anomalies detected from the sample dataset:**
```bash
docker exec inventory-postgres psql -U postgres -d inventory -c \
  "SELECT anomaly_type, warehouse_id, product_id, details FROM inventory_anomalies ORDER BY detected_at DESC LIMIT 10;"
```
You should see `unfulfilled_order` rows and, for `WH-002`/`SKU-00099`, a `volume_spike` row reporting `net_delta` around `-320` and `event_count: 40`.

**The serving API:**
```bash
curl http://localhost:8001/inventory/WH-001/SKU-00001
curl http://localhost:8001/stockout-prediction/WH-001/SKU-00001
curl http://localhost:8001/reorder-recommendations?limit=10
```

**Grafana dashboard** — open [http://localhost:3000](http://localhost:3000) (`admin` / `admin`, or `$GRAFANA_ADMIN_PASSWORD` if you set one): the pre-provisioned "inventory-pipeline" dashboard shows throughput, DLQ rate, freshness, and anomaly rate.

**Airflow** — open [http://localhost:8080](http://localhost:8080) to see the `inventory_storage_tiering` DAG (runs daily; trigger it manually from the UI to test hot→warm→cold tiering immediately).

**Prometheus alerts** — [http://localhost:9090/alerts](http://localhost:9090/alerts) shows the rules in `monitoring/alert_rules.yml` (e.g. `PipelineFreshnessStale`, `HighDeadLetterRate`).

## 8. Run the test suite

```bash
pytest tests/ -v
```

All 55 tests are infra-independent (pure functions, `fakeredis`, or API tests that never touch a live database) and should pass regardless of whether the containers above are running:

```
======================= 55 passed in ~13s ========================
```

Lint with:
```bash
ruff check .
```

## 9. Tear down

```bash
docker compose down
```

Stop the validator (`Ctrl+C`) and the Spark job:
```bash
docker exec inventory-spark bash -c "pkill -f SparkSubmit"
```

To also wipe all persisted data (Postgres, DuckDB, MinIO, Redpanda, Grafana, Airflow volumes) — **destructive, cannot be undone**:
```bash
docker compose down -v
```

## Troubleshooting

If something doesn't come up cleanly the first time, check [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) first — it documents every real issue hit building and adversarially testing this pipeline (Windows/Spark quirks, Git Bash path mangling, Docker Desktop not auto-starting, Kafka/Redpanda listener configuration, and the full 10-scenario failure-injection QA pass) with root causes and fixes, not just symptoms.
