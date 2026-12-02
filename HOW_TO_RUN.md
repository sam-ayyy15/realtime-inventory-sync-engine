# How to Run This Project

## 1. Prerequisites

- **Docker Desktop**, running.
- **Python 3.10+** (developed and tested on 3.12).
- **Free host ports:** `19092`, `5432`, `6379`, `8000`, `8001`. The runner checks these first and names any container that's in the way.

The stack uses about 1.2 GB of memory, so Docker's default share of an 8 GB laptop is plenty.

## 2. Run the demo (one command)

On Windows, double-click **`start.bat`**. Or run it by hand:

```bash
python -m venv .venv
.venv\Scripts\activate          # macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
python scripts/run_pipeline.py
```

It takes about 4 minutes; the first run is slower because Docker images and Spark's connector jars download. Steps:

1. Runs the unit tests.
2. Checks Docker, ports and memory.
3. Starts the 5 containers and applies the Postgres schema.
4. Resets the demo data (empty topics, tables, Redis, Spark checkpoints), so every run gives the same result.
5. Starts the validator.
6. Replays the real trading day into Kafka.
7. Waits for the validator to check every event, then starts the Spark job.
8. Waits until this run's data is fully processed.
9. Checks every result against expectations and opens `reports/pipeline_report.html`.

The terminal shows each check as `[PASS]` or `[FAIL]`. The HTML report is the thing to show people: one file that works offline.

Options: `--no-browser` (don't open the report), `--skip-tests`.

## 3. Look around while it's running

- **Report:** `reports/pipeline_report.html`
- **API docs:** http://localhost:8001/docs. Try `/reorder-recommendations?limit=10` or `/inventory/21137`. Two minutes after the replay ends, every data endpoint returns **503**. That's the freshness gate working: the API refuses to serve stale stock. Re-run the demo for fresh data.
- **Validator counters:** http://localhost:8000/metrics
- **Validator log:** `.run/validator.log`
- **Postgres:** `docker exec -it inventory-postgres psql -U postgres -d inventory`, then e.g. `SELECT anomaly_type, warehouse_id, product_id FROM inventory_anomalies;`

## 4. Stop

```bash
python scripts/run_pipeline.py --down          # stop the validator, the Spark job and the containers
python scripts/run_pipeline.py --down --wipe   # also delete all Docker volumes (stop.bat does this)
```

## 5. Tests and lint

```bash
pytest tests/ -v
ruff check .
```

The tests need no running containers (pure functions, `fakeredis`, FastAPI's TestClient).

## 6. The data

The demo replays **9 December 2011** from **Online Retail II**: every real transaction of a UK online retailer, from the UCI Machine Learning Repository (CC BY 4.0). The prepared one-day slice is committed in `sample_data/real/`, so the demo runs offline. `manifest.json` in that folder lists every expected outcome.

To rebuild the slice, or to replay a different day:

```bash
python scripts/prepare_real_data.py                          # downloads the ~45 MB source once into data/raw/
python scripts/prepare_real_data.py --replay-date 2011-12-08
```

## 7. Running the pieces by hand

To see each layer separately (from the repo root, venv active, containers up via `docker compose up -d`):

```bash
python -m validation.validator_service      # terminal 1
python scripts/load_real_data.py            # terminal 2: replay the day
docker exec -d inventory-spark bash -c "cd /opt/inventory-pipeline && /opt/spark/bin/spark-submit \
  --master local[2] --conf spark.driver.memory=1g --conf spark.sql.shuffle.partitions=4 \
  --conf spark.sql.streaming.kafka.useDeprecatedOffsetFetching=true \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7,org.postgresql:postgresql:42.7.3 \
  spark/inventory_pipeline.py > /tmp/spark-submit.log 2>&1"
python scripts/generate_report.py           # within 2 minutes, while the data is fresh
```

Two details:

- The `useDeprecatedOffsetFetching=true` flag is required. Without it, Spark can hang on startup against Redpanda.
- For a replay, start Spark only once the validator has finished (watch `/metrics`). Otherwise Spark's watermark jumps ahead and fulfilments are dropped as late. `docs/TROUBLESHOOTING.md` explains why.

If anything goes wrong, check [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md).
