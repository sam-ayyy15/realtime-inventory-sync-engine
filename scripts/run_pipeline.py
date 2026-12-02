"""One command to run the whole demo end to end.

    Real orders -> Kafka -> Validator -> Spark -> Postgres -> API -> Report

Steps: run the tests, start the containers, reset the demo data, start the
validator, replay one real trading day (UCI Online Retail II, 9 Dec 2011)
into Kafka, start the Spark streaming job, wait until this run's data is
fully processed, then check every result against the expected outcomes and
write reports/pipeline_report.html.

Every run starts from a clean slate (topics, tables, Redis, Spark
checkpoints), so the same input always gives the same report.

Usage:
    python scripts/run_pipeline.py              # full demo, opens the report
    python scripts/run_pipeline.py --no-browser # don't open the report
    python scripts/run_pipeline.py --down       # stop everything
    python scripts/run_pipeline.py --down --wipe  # stop and delete all data volumes
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import webbrowser
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

ROOT = Path(__file__).parent.parent
RUN_DIR = ROOT / ".run"
VALIDATOR_PID_FILE = RUN_DIR / "validator.pid"
VALIDATOR_LOG_FILE = RUN_DIR / "validator.log"
LOAD_RUN_FILE = RUN_DIR / "last_load.json"  # written by load_real_data.py
TESTS_FILE = RUN_DIR / "tests.json"  # read by generate_report.py
REPORT_PATH = ROOT / "reports" / "pipeline_report.html"
MANIFEST_PATH = ROOT / "sample_data" / "real" / "manifest.json"

CONTAINERS = ["inventory-redpanda", "inventory-postgres", "inventory-redis", "inventory-api"]
PORTS = {19092: "Redpanda (Kafka)", 5432: "Postgres", 6379: "Redis", 8000: "validator metrics", 8001: "API"}
MEMORY_NEEDED_GB = 2.5

SPARK_LOG = "/tmp/spark-submit.log"
SPARK_SUBMIT_CMD = (
    "cd /opt/inventory-pipeline && /opt/spark/bin/spark-submit "
    "--master local[2] "
    "--conf spark.driver.memory=1g "
    "--conf spark.sql.shuffle.partitions=4 "
    # Avoids a startup hang of Spark's Kafka client against Redpanda.
    "--conf spark.sql.streaming.kafka.useDeprecatedOffsetFetching=true "
    "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7,org.postgresql:postgresql:42.7.3 "
    f"spark/inventory_pipeline.py > {SPARK_LOG} 2>&1"
)


# ---------------------------------------------------------------- output


def step(msg: str) -> None:
    print(f"\n==> {msg}", flush=True)


def ok(msg: str) -> None:
    print(f"    OK  {msg}", flush=True)


def note(msg: str) -> None:
    print(f"        {msg}", flush=True)


def warn(msg: str) -> None:
    print(f"    !!  {msg}", flush=True)


def die(msg: str) -> None:
    print(f"    XX  {msg}", flush=True)
    sys.exit(1)


# ---------------------------------------------------------------- helpers


def run(cmd: list[str], **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, **kwargs)


def docker_exec(container: str, *args: str) -> subprocess.CompletedProcess:
    return run(["docker", "exec", container, *args])


def psql(sql: str) -> subprocess.CompletedProcess:
    user = os.environ.get("POSTGRES_USER", "postgres")
    db = os.environ.get("POSTGRES_DB", "inventory")
    return docker_exec("inventory-postgres", "psql", "-At", "-v", "ON_ERROR_STOP=1", "-U", user, "-d", db, "-c", sql)


def psql_count(sql: str) -> int:
    try:
        return int(psql(sql).stdout.strip())
    except ValueError:
        return 0


def venv_python() -> str:
    for candidate in (ROOT / ".venv" / "Scripts" / "python.exe", ROOT / ".venv" / "bin" / "python"):
        if candidate.exists():
            return str(candidate)
    return sys.executable


def topic_config() -> dict:
    import yaml

    return yaml.safe_load((ROOT / "kafka" / "topic-config.yml").read_text())["topics"]


def validator_metric(name: str) -> float:
    """Sums one counter from the validator's /metrics page (all labels)."""
    try:
        with urlopen("http://localhost:8000/metrics", timeout=5) as resp:
            text = resp.read().decode()
    except (URLError, OSError):
        return 0.0
    return sum(float(line.rsplit(" ", 1)[1]) for line in text.splitlines() if line.startswith(name))


# ---------------------------------------------------------------- steps


def run_tests() -> None:
    step("Running the test suite")
    result = run([venv_python(), "-m", "pytest", "tests/", "-q", "-p", "no:cacheprovider"])
    lines = [ln for ln in result.stdout.splitlines() if " passed" in ln or " failed" in ln]
    summary = lines[-1].strip("= ") if lines else "no summary"
    RUN_DIR.mkdir(exist_ok=True)
    TESTS_FILE.write_text(json.dumps({"passed": result.returncode == 0, "summary": summary}))
    if result.returncode == 0:
        ok(summary)
    else:
        print(result.stdout[-3000:])
        warn(f"Some tests failed ({summary}) - continuing, the report will show it.")


def check_docker() -> None:
    step("Checking Docker, free ports and memory")
    if run(["docker", "info"]).returncode != 0:
        die("Docker isn't running. Start Docker Desktop and run this again.")

    # Fail early, naming the container, if another project holds a port.
    for port, owner in PORTS.items():
        with socket.socket() as sock:
            sock.settimeout(0.5)
            if sock.connect_ex(("127.0.0.1", port)) != 0:
                continue
        holders = run(["docker", "ps", "--filter", f"publish={port}", "--format", "{{.Names}}"]).stdout.split()
        if any(h.startswith("inventory-") for h in holders) or (port == 8000 and VALIDATOR_PID_FILE.exists()):
            continue  # ours, from an earlier run
        who = f"container {', '.join(holders)} (stop it: docker stop {' '.join(holders)})" if holders else "another program"
        die(f"Port {port} ({owner}) is already in use by {who}.")
    ok("All ports are free.")

    mem = run(["docker", "info", "--format", "{{.MemTotal}}"]).stdout.strip()
    if mem.isdigit():
        gb = int(mem) / 1024**3
        if gb < MEMORY_NEEDED_GB:
            warn(
                f"Docker has only {gb:.1f}GB of RAM (this stack wants ~{MEMORY_NEEDED_GB}GB). If containers get "
                "killed, add [wsl2] memory=5GB to %UserProfile%\\.wslconfig and restart Docker Desktop."
            )
        else:
            ok(f"Docker has {gb:.1f}GB of RAM.")


def start_containers() -> None:
    step("Starting containers (the first run also downloads images and builds the API)")
    if subprocess.run(["docker", "compose", "up", "-d", "--build", "--remove-orphans"], cwd=ROOT).returncode != 0:
        die("docker compose up failed - see the output above.")

    pending = set(CONTAINERS)
    deadline = time.time() + 150
    while pending and time.time() < deadline:
        for name in list(pending):
            status = run(["docker", "inspect", "--format", "{{.State.Health.Status}}", name]).stdout.strip()
            if status == "healthy":
                pending.discard(name)
        time.sleep(2)
    if pending:
        die(f"Not healthy after 150s: {', '.join(sorted(pending))}. Check `docker compose ps`.")
    ok("Redpanda, Postgres, Redis and the API are healthy.")

    # Postgres only runs schema.sql on a new volume; the script is idempotent.
    result = run(
        ["docker", "exec", "-i", "inventory-postgres", "psql", "-q", "-v", "ON_ERROR_STOP=1",
         "-U", os.environ.get("POSTGRES_USER", "postgres"), "-d", os.environ.get("POSTGRES_DB", "inventory")],
        input=(ROOT / "postgres" / "schema.sql").read_text(),
    )
    if result.returncode != 0:
        die(f"Applying postgres/schema.sql failed: {result.stderr.strip()}")
    ok("Postgres schema applied.")


def stop_validator() -> None:
    if not VALIDATOR_PID_FILE.exists():
        return
    pid = VALIDATOR_PID_FILE.read_text().strip()
    kill = ["taskkill", "/PID", pid, "/F"] if sys.platform == "win32" else ["kill", pid]
    subprocess.run(kill, capture_output=True)
    VALIDATOR_PID_FILE.unlink()


def spark_job_running() -> bool:
    return docker_exec("inventory-spark", "pgrep", "-f", "SparkSubmit").returncode == 0


def stop_spark_job() -> None:
    docker_exec("inventory-spark", "pkill", "-f", "SparkSubmit")
    for _ in range(15):
        if not spark_job_running():
            return
        time.sleep(1)


def reset_demo_data() -> None:
    """Empties topics, tables, Redis and Spark checkpoints so runs are repeatable."""
    step("Resetting demo data")
    stop_validator()
    stop_spark_job()
    config = topic_config()
    for topic in config:
        docker_exec("inventory-redpanda", "rpk", "topic", "delete", topic)
    docker_exec("inventory-redpanda", "rpk", "group", "delete", "inventory-validator")
    truncate = psql(
        "TRUNCATE inventory_events, inventory_current, inventory_window_aggregates, inventory_anomalies, demand_baseline"
    )
    if truncate.returncode != 0:
        die(f"Could not empty the Postgres tables: {truncate.stderr.strip()}")
    docker_exec("inventory-redis", "redis-cli", "FLUSHALL")
    docker_exec("inventory-spark", "rm", "-rf", "/tmp/spark-checkpoints")

    # Spark doesn't recover if it subscribes before a topic exists.
    for name, spec in config.items():
        result = docker_exec(
            "inventory-redpanda", "rpk", "topic", "create", name,
            "-p", str(spec["partitions"]), "-r", str(spec["replication_factor"]),
            "-c", f"retention.ms={spec['retention_ms']}",
        )
        if result.returncode != 0 and "TOPIC_ALREADY_EXISTS" not in result.stdout + result.stderr:
            die(f"Could not create topic {name}: {(result.stdout + result.stderr).strip()}")
    ok(f"Empty tables, empty dedup cache, {len(config)} fresh Kafka topics.")


def start_validator() -> None:
    step("Starting the validator (Avro schema -> business rules -> Redis dedup)")
    RUN_DIR.mkdir(exist_ok=True)
    log = open(VALIDATOR_LOG_FILE, "w")
    proc = subprocess.Popen(
        [venv_python(), "-u", "-m", "validation.validator_service"],  # -u: unbuffered log
        cwd=ROOT,
        stdout=log,
        stderr=subprocess.STDOUT,
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0,
    )
    VALIDATOR_PID_FILE.write_text(str(proc.pid))
    time.sleep(4)
    if proc.poll() is not None:
        print(VALIDATOR_LOG_FILE.read_text(errors="replace")[-2000:])
        die(f"The validator exited straight away (code {proc.returncode}) - log above.")
    ok(f"Running (log: {VALIDATOR_LOG_FILE.relative_to(ROOT)}).")


def replay_real_day() -> None:
    step("Replaying a real trading day into Kafka (UCI Online Retail II, 9 Dec 2011)")
    if subprocess.run([venv_python(), "-u", "scripts/load_real_data.py"], cwd=ROOT).returncode != 0:
        die("Replay failed - are Redpanda (localhost:19092) and Postgres reachable?")


def wait_for_validator(timeout: int = 300) -> None:
    """Waits until the validator has handled every replayed event.

    Spark starts after this so its first batch contains both orders and
    fulfilments. Otherwise the orders alone would move the watermark hours
    ahead and the fulfilments would be dropped as late.
    """
    step("Waiting for the validator to check every event")
    sent = json.loads(LOAD_RUN_FILE.read_text())["deltas_sent"]
    deadline = time.time() + timeout
    while time.time() < deadline:
        # Invalid JSON isn't included in the processed count.
        handled = validator_metric("validator_events_processed_total") + validator_metric(
            'validator_events_dlq_total{reason="invalid_json"}'
        )
        if handled >= sent:
            ok(f"All {int(handled):,} events checked.")
            return
        note(f"{int(handled):,}/{sent:,} checked")
        time.sleep(5)
    warn("The validator didn't finish in time - continuing; the report will show what's missing.")


def start_spark_job(timeout: int = 150) -> None:
    step("Starting the Spark streaming job (inside the spark container)")
    # The container installs psycopg2 at startup; wait for it.
    deadline = time.time() + 90
    while docker_exec("inventory-spark", "python3", "-c", "import psycopg2").returncode != 0:
        if time.time() > deadline:
            die("psycopg2 never finished installing in the spark container - see `docker logs inventory-spark`.")
        time.sleep(2)

    subprocess.run(["docker", "exec", "-d", "inventory-spark", "bash", "-c", SPARK_SUBMIT_CMD], cwd=ROOT)
    note("The first run downloads the Kafka/Postgres connector jars (~60s, cached afterwards).")
    deadline = time.time() + timeout
    while time.time() < deadline:
        log = docker_exec("inventory-spark", "cat", SPARK_LOG).stdout
        if "streaming queries started" in log:  # printed by spark/inventory_pipeline.py
            ok("Streaming queries are running.")
            return
        if "Traceback" in log and not spark_job_running():
            break
        time.sleep(5)
    print(docker_exec("inventory-spark", "tail", "-n", "25", SPARK_LOG).stdout)
    die("The Spark job didn't start - last log lines above.")


def wait_for_results(timeout: int = 420) -> None:
    """Waits until this run's events are in Postgres and its unfulfilled orders are flagged.

    Rows are matched by the run's id suffix.
    """
    step("Waiting for Spark to process this run")
    load = json.loads(LOAD_RUN_FILE.read_text())
    expected = json.loads(MANIFEST_PATH.read_text())["expected"]
    want_rows, want_unfulfilled = expected["deltas_reaching_hot_tier"], len(expected["unfulfilled_order_ids"])

    deadline = time.time() + timeout
    unfulfilled, unchanged_since = -1, time.time()
    while time.time() < deadline:
        rows = psql_count(
            f"SELECT count(*) FROM inventory_events "
            f"WHERE idempotency_key LIKE '%:{load['nonce']}' AND warehouse_id <> 'WH-SYSTEM'"
        )
        flagged = psql_count(
            f"SELECT count(*) FROM inventory_anomalies "
            f"WHERE anomaly_type = 'unfulfilled_order' AND detected_at >= '{load['started_at']}'"
        )
        if flagged != unfulfilled:
            unfulfilled, unchanged_since = flagged, time.time()
        note(f"hot tier {rows:,}/{want_rows:,} events | unfulfilled orders flagged {flagged}/{want_unfulfilled}")
        # Stop when counts match, or when they stop changing (the report shows any gap).
        if rows >= want_rows and (flagged >= want_unfulfilled or time.time() - unchanged_since > 45):
            ok("This run is fully processed.")
            return
        if not spark_job_running():
            print(docker_exec("inventory-spark", "tail", "-n", "25", SPARK_LOG).stdout)
            die("The Spark job stopped - last log lines above.")
        time.sleep(5)
    warn("Timed out waiting - writing the report anyway so it shows what's missing.")


def write_report(open_browser: bool) -> None:
    step("Checking results against expectations and writing the report")
    subprocess.run([venv_python(), "-u", "scripts/generate_report.py"], cwd=ROOT)
    if REPORT_PATH.exists() and open_browser:
        webbrowser.open(REPORT_PATH.resolve().as_uri())


def print_summary() -> None:
    step("Done - everything is still running")
    note(f"Report:        {REPORT_PATH.relative_to(ROOT)} (any browser, works offline)")
    note("API docs:      http://localhost:8001/docs (returns 503 once data is >120s old: the freshness gate)")
    note(f"Validator log: {VALIDATOR_LOG_FILE.relative_to(ROOT)}")
    note("Stop:          python scripts/run_pipeline.py --down")


def teardown(wipe: bool) -> None:
    step("Stopping the validator, the Spark job and the containers")
    stop_validator()
    if run(["docker", "info"]).returncode == 0:
        docker_exec("inventory-spark", "pkill", "-f", "SparkSubmit")
        subprocess.run(["docker", "compose", "down", "--remove-orphans"] + (["-v"] if wipe else []), cwd=ROOT)
    ok("Stopped." + (" Data volumes deleted." if wipe else " Data volumes kept (add --wipe to delete them)."))


def main() -> None:
    # Windows consoles may not default to UTF-8.
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
    if not (ROOT / ".env").exists():
        shutil.copy(ROOT / ".env.example", ROOT / ".env")
    from dotenv import load_dotenv

    load_dotenv(ROOT / ".env")  # Postgres user/db for the psql calls below

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--no-browser", action="store_true", help="Don't open the report when done.")
    parser.add_argument("--skip-tests", action="store_true", help="Don't run the test suite first.")
    parser.add_argument("--down", action="store_true", help="Stop everything this script started.")
    parser.add_argument("--wipe", action="store_true", help="With --down: also delete all data volumes.")
    args = parser.parse_args()

    print("\nREAL-TIME INVENTORY SYNC ENGINE")
    print("Real orders -> Kafka -> Validator -> Spark -> Postgres -> API -> Report")

    if args.down:
        teardown(args.wipe)
        return
    if not args.skip_tests:
        run_tests()
    check_docker()
    start_containers()
    reset_demo_data()
    start_validator()
    replay_real_day()
    wait_for_validator()
    start_spark_job()
    wait_for_results()
    write_report(open_browser=not args.no_browser)
    print_summary()


if __name__ == "__main__":
    main()
