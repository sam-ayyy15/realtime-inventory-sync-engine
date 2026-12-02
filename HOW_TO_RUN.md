# How to Run This Project

For *why* things are built this way, see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). For real bugs found while building and stress-testing it, see [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md).

## 1. Prerequisites

- **Docker Desktop**, running.
- **Python 3.10+** (developed and tested on 3.12).
- **Memory.** The default stack (everything except Airflow) needs about 3.3 GB inside Docker; Airflow adds about 1 GB. On an 8 GB Windows laptop, WSL gives Docker only about 3.5 GB by default. If containers get killed or everything slows to a crawl, give WSL more memory: create `%UserProfile%\.wslconfig` with

  ```ini
  [wsl2]
  memory=5GB
  ```

  then run `wsl --shutdown` and restart Docker Desktop.
- **Free host ports:** `5432`, `6379`, `8000`, `8001`, `9000`, `9001`, `9090`, `3000`, `9187`, `19092`, plus `8080` if you use Airflow. The runner checks these first and names the container that's in the way. A common culprit is another project's Airflow on 8080 with `restart: always`, which comes back every time Docker Desktop starts.

## 2. One command: the full demo

```bash
python -m venv .venv
.venv\Scripts\activate          # macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
python scripts/run_pipeline.py
```

On Windows, `start.bat` does all of the above.

What it does, in order:

1. Runs the test suite.
2. Runs pre-flight checks for ports and Docker memory.
3. Starts the containers (`docker compose up`).
4. Applies the Postgres schema.
5. Resets the demo state, so every run produces the same numbers.
6. Creates the Kafka topics.
7. Starts the validator.
8. Replays a real retail trading day into Kafka.
9. Waits for the validator to finish.
10. Starts the Spark streaming job.
11. Waits until this run's data is fully processed.
12. Checks the results against expectations and opens `reports/pipeline_report.html`.

A run takes about 3–5 minutes (the first run takes longer while Docker images and Spark's connector jars download).

The terminal prints each correctness check as `[PASS]` or `[FAIL]`. The HTML report is the thing to show people. It's a single self-contained file that works offline, and it covers:

- expected vs. actual for every check
- what the pipeline caught, with product names
- live API responses
- what's real and what's modelled

Useful flags:

| Flag | Effect |
|---|---|
| `--with-airflow` | Also start Airflow (hot → warm → cold tiering DAG, UI on :8080). Needs ~1 GB more RAM. |
| `--keep-data` | Don't reset demo state first. |
| `--dataset synthetic` | Use the old generated dataset instead of real data. |
| `--no-browser` | Don't open the report. |
| `--skip-tests` / `--skip-dbt` | Skip those steps. |
| `--down` / `--down --wipe` | Stop everything / also delete all Docker volumes. |

> **Windows PowerShell 5.1 tip:** if you pipe the output (`| Tee-Object`), box-drawing characters show up as `ΓöÇ`. That's PowerShell decoding UTF-8 with an old codepage, not a bug in the run. Run without the pipe, or first run `[Console]::OutputEncoding = [Text.UTF8Encoding]::new()`.

## 3. The data

The demo replays **9 December 2011** from **Online Retail II** (UCI Machine Learning Repository, dataset 502, CC BY 4.0). That dataset contains every real transaction of a UK online retailer. The day has:

- 1,618 order lines across 44 invoices
- 1,081 products
- real cancellations
- real data-quality problems, including an 80,995-unit order entered by mistake and cancelled 12 minutes later

The prepared slice is committed in `sample_data/real/`, so the demo works offline. To rebuild it, or to pick another day:

```bash
python scripts/prepare_real_data.py                        # downloads the ~45MB source once into data/raw/
python scripts/prepare_real_data.py --replay-date 2011-12-08
```

No public dataset publishes per-warehouse stock levels, so some fields are modelled. Each one is labelled in the code and in the report:

- **Warehouse:** routed by customer country (UK / EU / Nordic).
- **Opening stock:** the day's demand plus 0.5–60 days of cover, based on each product's real 28-day history.
- **Fulfilment delay:** 10–90 s after the order.

A small set of **injected faults** gives every safety net something to catch. Their expected outcomes are written to `sample_data/real/manifest.json` before any run:

- 10 dropped fulfilments
- 20 duplicate redeliveries
- 10 malformed or invalid events

## 4. Running pieces by hand

If you want to see each layer separately (all from the repo root, venv active):

```bash
docker compose up -d                                  # add --profile tiering for Airflow
python -m validation.validator_service                # terminal 1: Avro -> Great Expectations -> Redis dedup
python scripts/load_real_data.py                      # replay the real day into Kafka
docker exec -d inventory-spark bash -c "cd /opt/inventory-pipeline && /opt/spark/bin/spark-submit \
  --master local[2] --conf spark.driver.memory=1g --conf spark.sql.shuffle.partitions=4 \
  --conf spark.sql.streaming.kafka.useDeprecatedOffsetFetching=true \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7,org.postgresql:postgresql:42.7.3 \
  spark/inventory_pipeline.py > /tmp/spark-submit.log 2>&1"
python scripts/generate_report.py                     # within 2 minutes, while data is fresh
```

Two details:

- **`useDeprecatedOffsetFetching=true` is required.** Without it, Spark's Kafka AdminClient can hang on startup against Redpanda.
- **Spark starts after the replay has been validated.** That's deliberate for a bounded replay (see `docs/TROUBLESHOOTING.md`, "A replay can make Spark drop every fulfilment as late"). With live producers the order doesn't matter.

For continuous random traffic instead (to watch Grafana move):

```bash
python producers/warehouse_producer.py
python producers/order_producer.py   # separate terminal
```

## 5. Look around

- **Report:** `reports/pipeline_report.html`
- **API docs:** http://localhost:8001/docs. Try `/reorder-recommendations`, `/inventory/21137`, `/stockout-prediction/WH-UK/21137`. Two minutes after the last event, every endpoint returns **503**. That's the freshness gate working: the API refuses to serve stale stock.
- **Grafana:** http://localhost:3000 (`admin`/`admin`) for throughput, DLQ rate, freshness and anomalies.
- **Prometheus alerts:** http://localhost:9090/alerts
- **Hot tier directly:** `docker exec -it inventory-postgres psql -U postgres -d inventory`
- **Airflow** (with `--with-airflow`): http://localhost:8080, then trigger `inventory_storage_tiering`.

## 6. Tests and lint

```bash
pytest tests/ -v      # infra-independent: pure functions, fakeredis, FastAPI TestClient
ruff check .
```

## 7. Tear down

```bash
python scripts/run_pipeline.py --down          # stops validator, Spark job, containers
python scripts/run_pipeline.py --down --wipe   # also deletes all Docker volumes (destructive)
```
