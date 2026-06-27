"""One-click orchestrator for the full inventory sync pipeline.

Brings up every container, starts the two host-side processes (the
validator and the Spark streaming job, both run on the host rather than
fully inside Docker for the Windows-compatibility reasons documented in
docs/ARCHITECTURE.md / docs/TROUBLESHOOTING.md), loads the synthetic demo
dataset, and prints a live progress + results summary -- so the whole
thing runs end to end from a single command with no manual docker exec /
curl steps. Idempotent: safe to re-run while things are already up.

Usage:
    python scripts/run_pipeline.py            # start everything
    python scripts/run_pipeline.py --down     # tear everything down
    python scripts/run_pipeline.py --no-browser   # skip opening Grafana/API docs
"""

from __future__ import annotations

import argparse
import json
import shutil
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

API_BASE = "http://localhost:8001"
GRAFANA_URL = "http://localhost:3000/d/inventory-pipeline"

HEALTHCHECKED_CONTAINERS = [
    "inventory-redpanda",
    "inventory-postgres",
    "inventory-redis",
    "inventory-minio",
    "inventory-api",
]

SPARK_LOG_PATH = "/tmp/spark-submit.log"
SPARK_SUBMIT_CMD = (
    "cd /opt/inventory-pipeline && /opt/spark/bin/spark-submit "
    "--master local[2] "
    "--conf spark.driver.memory=1g "
    "--conf spark.sql.shuffle.partitions=4 "
    "--conf spark.sql.streaming.kafka.useDeprecatedOffsetFetching=true "
    "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7,org.postgresql:postgresql:42.7.3 "
    f"spark/inventory_pipeline.py > {SPARK_LOG_PATH} 2>&1"
)


# --------------------------------------------------------------------------
# Terminal presentation only -- colors, banners, and table borders. Nothing
# below this block changes what the script does, only how it looks while
# doing it.
# --------------------------------------------------------------------------


class _C:
    RESET = "\033[0m"
    BOLD = "\033[1m"
    DIM = "\033[2m"
    CYAN = "\033[36m"
    GREEN = "\033[32m"
    YELLOW = "\033[33m"
    RED = "\033[31m"
    MAGENTA = "\033[35m"


def _setup_terminal() -> None:
    """Modern Windows consoles support ANSI colors and UTF-8, but neither is
    on by default: ANSI needs SetConsoleMode once per process (otherwise
    color codes print as literal garbage characters), and stdout's encoding
    defaults to the system codepage (cp1252 here) rather than UTF-8 -
    confirmed live: piping this script's output (e.g. through `| tee`, or
    whenever stdout isn't a real console) crashed with
    UnicodeEncodeError the moment a box-drawing character was printed.
    reconfigure(..., errors="replace") makes that impossible regardless of
    where stdout ends up.
    """
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass

    if sys.platform != "win32":
        return
    try:
        import ctypes

        kernel32 = ctypes.windll.kernel32
        handle = kernel32.GetStdHandle(-11)  # STD_OUTPUT_HANDLE
        mode = ctypes.c_uint32()
        if kernel32.GetConsoleMode(handle, ctypes.byref(mode)):
            kernel32.SetConsoleMode(handle, mode.value | 0x0004)  # ENABLE_VIRTUAL_TERMINAL_PROCESSING
    except Exception:
        pass  # Worst case, colors don't render -- never worth crashing over.


def _banner() -> None:
    title = "REAL-TIME INVENTORY SYNC ENGINE  ·  One-Click Pipeline Runner"
    width = len(title) + 4
    bar = "═" * width
    print(f"\n{_C.MAGENTA}{_C.BOLD}{bar}{_C.RESET}")
    print(f"{_C.MAGENTA}{_C.BOLD}  {title}{_C.RESET}")
    print(f"{_C.MAGENTA}{_C.BOLD}{bar}{_C.RESET}")


def step(msg: str) -> None:
    width = max(len(msg) + 6, 64)
    print(f"\n{_C.CYAN}{'─' * width}{_C.RESET}")
    print(f"{_C.CYAN}{_C.BOLD}  ▶ {msg}{_C.RESET}")
    print(f"{_C.CYAN}{'─' * width}{_C.RESET}")


def info(msg: str) -> None:
    lowered = msg.lower()
    if any(k in lowered for k in ("fail", "crash", "died", "error", "couldn't", "could not", "refused")):
        mark, color = "✗", _C.RED
    elif any(k in lowered for k in ("still waiting", "didn't report", "unexpected result", "isn't")):
        mark, color = "!", _C.YELLOW
    elif any(
        k in lowered
        for k in ("healthy", "passed", "fresh", "created", "started", "submitted", "stopped", "done.", "already")
    ):
        mark, color = "✓", _C.GREEN
    else:
        mark, color = "·", _C.DIM
    print(f"  {color}{mark}{_C.RESET} {msg}")


def warn(msg: str) -> None:
    print(f"  {_C.YELLOW}!{_C.RESET} {msg}")


def fail(msg: str) -> None:
    print(f"  {_C.RED}{_C.BOLD}✗ {msg}{_C.RESET}")


def progress_dot() -> None:
    print(f"{_C.DIM}.{_C.RESET}", end="", flush=True)


def run(cmd: list[str], **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, **kwargs)


def docker_ready() -> bool:
    return run(["docker", "info"]).returncode == 0


def ensure_docker_running(timeout: int = 120) -> None:
    step("Checking Docker Desktop")
    if docker_ready():
        info("Docker is already running.")
        return

    if sys.platform != "win32":
        fail("Docker is not running and this script can only auto-start it on Windows.")
        fail("Start Docker (or your Docker daemon) and re-run this script.")
        sys.exit(1)

    docker_desktop = Path(r"C:\Program Files\Docker\Docker\Docker Desktop.exe")
    if not docker_desktop.exists():
        fail("Docker is not running and Docker Desktop wasn't found at the default install path.")
        fail("Start Docker Desktop manually and re-run this script.")
        sys.exit(1)

    info("Docker isn't running yet -- launching Docker Desktop...")
    subprocess.Popen([str(docker_desktop)])

    waited = 0
    while waited < timeout:
        if docker_ready():
            info(f"Docker is ready (took {waited}s).")
            return
        time.sleep(3)
        waited += 3
        progress_dot()
    print()
    fail(f"Docker still isn't responding after {timeout}s. Check Docker Desktop and re-run.")
    sys.exit(1)


def ensure_env_file() -> None:
    env_file = ROOT / ".env"
    if not env_file.exists():
        shutil.copy(ROOT / ".env.example", env_file)
        info("Created .env from .env.example (defaults match docker-compose.yml).")


def compose_up() -> None:
    step("Starting containers (docker compose up -d) -- first run also builds the API image")
    result = subprocess.run(["docker", "compose", "up", "-d", "--build"], cwd=ROOT)
    if result.returncode != 0:
        fail("docker compose up failed -- see output above.")
        sys.exit(1)


def container_health(name: str) -> str:
    result = run(["docker", "inspect", "--format", "{{.State.Health.Status}}", name])
    return result.stdout.strip() if result.returncode == 0 else "missing"


def ensure_topics() -> None:
    # kafka/topic-config.yml documents that topics are "created imperatively
    # via `rpk topic create` during setup" - but nothing in this repo (not
    # HOW_TO_RUN.md, not docker-compose.yml) actually does that. On a fresh
    # Redpanda (after --wipe, or a brand new clone) the topics genuinely
    # don't exist yet, and Spark's Kafka source subscribing to a
    # not-yet-existent topic doesn't recover - confirmed live: it logs one
    # "unknown topic or partition" warning and then hangs forever, never
    # writing a single row. Creating topics up front removes the race
    # entirely instead of hoping auto-creation wins a timing race.
    step("Creating Kafka topics on Redpanda (kafka/topic-config.yml)")
    import yaml

    config = yaml.safe_load((ROOT / "kafka" / "topic-config.yml").read_text())
    for name, spec in config["topics"].items():
        result = run(
            [
                "docker", "exec", "inventory-redpanda", "rpk", "topic", "create", name,
                "-p", str(spec["partitions"]),
                "-r", str(spec["replication_factor"]),
                "-c", f"retention.ms={spec['retention_ms']}",
            ]
        )
        output = result.stdout + result.stderr
        if "TOPIC_ALREADY_EXISTS" in output:
            info(f"{name}: already exists")
        elif result.returncode == 0 and "OK" in output:
            info(f"{name}: created")
        else:
            info(f"{name}: unexpected result -- {output.strip()}")


def wait_for_healthy_containers(timeout: int = 90) -> None:
    step("Waiting for Redpanda, Postgres, Redis, MinIO, and the API to report healthy")
    deadline = time.time() + timeout
    pending = set(HEALTHCHECKED_CONTAINERS)
    while pending and time.time() < deadline:
        for name in list(pending):
            if container_health(name) == "healthy":
                info(f"{name}: healthy")
                pending.discard(name)
        if pending:
            time.sleep(3)
    if pending:
        warn(f"Still waiting on: {', '.join(sorted(pending))} -- continuing anyway, check `docker compose ps`.")
    else:
        info("All core containers are healthy.")


def venv_python() -> str:
    candidate = ROOT / ".venv" / "Scripts" / "python.exe"
    return str(candidate) if candidate.exists() else sys.executable


def validator_running() -> bool:
    if not VALIDATOR_PID_FILE.exists():
        return False
    pid = int(VALIDATOR_PID_FILE.read_text().strip())
    check = subprocess.run(["tasklist", "/FI", f"PID eq {pid}"], capture_output=True, text=True)
    return str(pid) in check.stdout


def start_validator() -> None:
    step("Starting the validator service (schema check -> Great Expectations -> Redis dedup)")
    RUN_DIR.mkdir(exist_ok=True)
    if validator_running():
        info("Validator is already running.")
        return

    log = open(VALIDATOR_LOG_FILE, "w")
    creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
    proc = subprocess.Popen(
        [venv_python(), "-m", "validation.validator_service"],
        cwd=ROOT,
        stdout=log,
        stderr=subprocess.STDOUT,
        creationflags=creationflags,
    )
    VALIDATOR_PID_FILE.write_text(str(proc.pid))
    info(f"Validator started (pid {proc.pid}, logging to {VALIDATOR_LOG_FILE.relative_to(ROOT)}).")
    time.sleep(3)


def spark_job_running() -> bool:
    result = run(["docker", "exec", "inventory-spark", "bash", "-c", "pgrep -f SparkSubmit"])
    return result.returncode == 0 and result.stdout.strip() != ""


def wait_for_psycopg2_in_spark(timeout: int = 60) -> bool:
    # docker-compose.yml's spark service pip-installs psycopg2-binary (which
    # spark/utils.py imports directly) on every container start, since the
    # base image doesn't ship it and the container is recreated from scratch
    # each time. Submitting spark-submit before that install finishes makes
    # the job die instantly with ModuleNotFoundError -- confirmed live.
    deadline = time.time() + timeout
    while time.time() < deadline:
        result = run(["docker", "exec", "inventory-spark", "python3", "-c", "import psycopg2"])
        if result.returncode == 0:
            return True
        time.sleep(2)
    return False


def start_spark_job(timeout: int = 90) -> None:
    step("Submitting the Spark Structured Streaming job inside the spark container")
    if spark_job_running():
        info("Spark streaming job is already running.")
        return

    if not wait_for_psycopg2_in_spark():
        fail("psycopg2 still isn't installed in the spark container after 60s -- check `docker logs inventory-spark`.")
        return

    subprocess.run(
        ["docker", "exec", "-d", "inventory-spark", "bash", "-c", SPARK_SUBMIT_CMD],
        cwd=ROOT,
    )
    info("Submitted. First run downloads Kafka/Postgres connector jars (cached afterward) -- can take ~60s.")
    deadline = time.time() + timeout
    while time.time() < deadline:
        if spark_job_running():
            info("Spark job process is alive.")
            return
        time.sleep(5)
        progress_dot()
    print()
    fail("Spark job didn't show up as running -- it may have crashed on startup. Last lines of its log:")
    log_tail = run(["docker", "exec", "inventory-spark", "bash", "-c", f"tail -n 25 {SPARK_LOG_PATH} 2>/dev/null"])
    for line in log_tail.stdout.splitlines():
        info(line)


def load_sample_data() -> None:
    step("Loading the synthetic demo dataset into Redpanda")
    # --events-per-second 0 disables load_sample_data.py's default 20/s replay
    # throttle: this is a one-shot bulk demo load, not a real-time simulation,
    # so there's no reason to spend ~36s trickling 718 events in one at a time.
    result = subprocess.run(
        [venv_python(), "scripts/load_sample_data.py", "--events-per-second", "0"], cwd=ROOT
    )
    if result.returncode != 0:
        fail("Loading sample data failed -- check that Redpanda is reachable on localhost:19092.")


def http_get_json(url: str, timeout: int = 5):
    with urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read())


def wait_for_fresh_pipeline(timeout: int = 240) -> dict | None:
    step("Waiting for the pipeline to process the dataset (polling /quality/status)")
    # Spark's Kafka source always starts from "earliest" (spark/inventory_pipeline.py),
    # and Redpanda's topic data isn't wiped between runs of this script (only
    # `--down --wipe` does that) -- so every repeated run reprocesses a bigger
    # backlog than the last. A short fixed timeout looks like a hang on a
    # well-used dev box; this one is generous and reports progress so it's
    # clear the wait is expected, not stuck.
    deadline = time.time() + timeout
    last = None
    last_print = time.time()
    last_alive_check = time.time()
    while time.time() < deadline:
        try:
            last = http_get_json(f"{API_BASE}/quality/status")
            if last.get("is_fresh"):
                info(f"Pipeline is fresh: {last}")
                return last
        except (URLError, OSError):
            pass
        time.sleep(5)
        if time.time() - last_alive_check >= 20:
            last_alive_check = time.time()
            if not spark_job_running():
                fail("The Spark streaming job died while waiting -- last lines of its log:")
                log_tail = run(
                    ["docker", "exec", "inventory-spark", "bash", "-c", f"tail -n 25 {SPARK_LOG_PATH} 2>/dev/null"]
                )
                for line in log_tail.stdout.splitlines():
                    info(line)
                return last
        if time.time() - last_print >= 15:
            elapsed = int(time.time() - (deadline - timeout))
            warn(f"still waiting ({elapsed}s elapsed) -- latest status: {last}")
            last_print = time.time()
    if last is not None:
        warn(f"Pipeline didn't report fresh in time, latest status: {last}")
        info(
            "If this keeps happening, the Redpanda topic backlog has likely grown large "
            "from repeated runs -- try `python scripts/run_pipeline.py --down --wipe` then re-run."
        )
    else:
        warn("Could not reach the API yet -- it may still be starting.")
    return last


def print_table(headers: list[str], rows: list[list[str]]) -> None:
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(str(cell)))

    def border(left: str, mid: str, right: str) -> str:
        return f"  {left}" + mid.join("─" * (w + 2) for w in widths) + right

    def fmt_row(cells, color: str = "") -> str:
        padded = "  ".join(f"{color}{str(c).ljust(w)}{_C.RESET}" for c, w in zip(cells, widths))
        return f"  {_C.DIM}│{_C.RESET} {padded}"

    print(border("┌", "┬", "┐"))
    print(fmt_row(headers, color=_C.BOLD + _C.CYAN))
    print(border("├", "┼", "┤"))
    for row in rows:
        print(fmt_row(row))
    print(border("└", "┴", "┘"))


def show_reorder_recommendations() -> None:
    step("Reorder recommendations (GET /reorder-recommendations)")
    try:
        recs = http_get_json(f"{API_BASE}/reorder-recommendations?limit=10")
    except (URLError, OSError) as exc:
        fail(f"API not reachable yet: {exc}")
        return
    if not recs:
        info("No products currently need reordering.")
        return
    print_table(
        ["warehouse", "product", "on_hand", "daily_use", "days_left", "reorder_qty"],
        [
            [r["warehouse_id"], r["product_id"], r["quantity_on_hand"], r["avg_daily_consumption"],
             r["days_until_stockout"], r["recommended_reorder_quantity"]]
            for r in recs
        ],
    )


def show_anomalies() -> None:
    step("Recently detected anomalies (from inventory_anomalies)")
    try:
        import psycopg2
        import psycopg2.extras
    except ImportError:
        info("psycopg2 not installed in this environment -- skipping.")
        return
    try:
        conn = psycopg2.connect(host="localhost", port=5432, dbname="inventory", user="postgres", password="postgres")
    except Exception as exc:
        fail(f"Could not connect to Postgres yet: {exc}")
        return
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                "SELECT anomaly_type, warehouse_id, product_id, details "
                "FROM inventory_anomalies ORDER BY detected_at DESC LIMIT 10"
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    if not rows:
        info("No anomalies recorded yet (give the pipeline a bit longer).")
        return
    print_table(
        ["type", "warehouse", "product", "details"],
        [[r["anomaly_type"], r["warehouse_id"], r["product_id"], str(r["details"])[:60]] for r in rows],
    )


def run_tests() -> None:
    step("Running the pytest suite (infra-independent, matches HOW_TO_RUN.md step 8)")
    result = subprocess.run([venv_python(), "-m", "pytest", "tests/", "-q"], cwd=ROOT)
    if result.returncode == 0:
        info("All tests passed.")
    else:
        fail("Some tests failed -- see output above.")


def run_dbt() -> None:
    step("Running dbt models + tests against the hot tier (validation/ + dbt/)")
    dbt_exe = ROOT / ".venv" / "Scripts" / "dbt.exe"
    dbt_cmd = str(dbt_exe) if dbt_exe.exists() else "dbt"
    # --project-dir/--profiles-dir are subcommand-level options in dbt's CLI,
    # not global ones -- they must come after `run`/`test`, not before.
    dir_args = ["--project-dir", "dbt", "--profiles-dir", "dbt"]
    run_result = subprocess.run([dbt_cmd, "run"] + dir_args, cwd=ROOT)
    if run_result.returncode != 0:
        fail("dbt run failed -- see output above.")
        return
    test_result = subprocess.run([dbt_cmd, "test"] + dir_args, cwd=ROOT)
    if test_result.returncode == 0:
        info("dbt models built and schema tests passed.")
    else:
        fail("dbt models built, but some schema tests failed -- see output above.")


def open_dashboards(no_browser: bool) -> None:
    if no_browser:
        return
    step("Opening dashboards")
    webbrowser.open(GRAFANA_URL)
    webbrowser.open(f"{API_BASE}/docs")
    info(f"Grafana: {GRAFANA_URL} (admin/admin)")
    info(f"API docs: {API_BASE}/docs")


def print_summary() -> None:
    step("Everything is running")
    info("Grafana:        http://localhost:3000  (admin/admin)")
    info("API docs:       http://localhost:8001/docs")
    info("Airflow:        http://localhost:8080  (trigger inventory_storage_tiering manually to test tiering)")
    info("Prometheus:     http://localhost:9090/alerts")
    info("Validator log:  .run/validator.log")
    info("Stop:            python scripts/run_pipeline.py --down")
    info("Stop + wipe data: python scripts/run_pipeline.py --down --wipe")


def teardown(wipe: bool) -> None:
    step("Stopping the validator")
    if VALIDATOR_PID_FILE.exists():
        pid = VALIDATOR_PID_FILE.read_text().strip()
        subprocess.run(["taskkill", "/PID", pid, "/F"], capture_output=True)
        VALIDATOR_PID_FILE.unlink()
        info(f"Stopped validator (pid {pid}).")
    else:
        info("Validator wasn't running (no pid file).")

    step("Stopping the Spark streaming job")
    subprocess.run(["docker", "exec", "inventory-spark", "bash", "-c", "pkill -f SparkSubmit"], capture_output=True)

    step("Stopping containers (docker compose down)")
    subprocess.run(["docker", "compose", "down"] + (["-v"] if wipe else []), cwd=ROOT)
    if wipe:
        info("Done. Data volumes were wiped (Postgres, DuckDB, MinIO, Redpanda, Grafana, Airflow) -- next run starts clean.")
    else:
        info("Done. Data volumes were kept; use --wipe to also clear them.")


def main() -> None:
    _setup_terminal()
    _banner()

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--down", action="store_true", help="Tear down everything started by this script.")
    parser.add_argument("--wipe", action="store_true", help="With --down, also wipe all data volumes (destructive).")
    parser.add_argument("--no-browser", action="store_true", help="Don't auto-open Grafana/API docs.")
    parser.add_argument("--skip-tests", action="store_true", help="Skip running the pytest suite.")
    parser.add_argument("--skip-dbt", action="store_true", help="Skip running dbt models/tests.")
    args = parser.parse_args()

    if args.down:
        teardown(args.wipe)
        return

    if not args.skip_tests:
        run_tests()

    ensure_docker_running()
    ensure_env_file()
    compose_up()
    wait_for_healthy_containers()
    ensure_topics()
    start_validator()
    start_spark_job()
    load_sample_data()
    wait_for_fresh_pipeline()
    show_anomalies()
    show_reorder_recommendations()
    if not args.skip_dbt:
        run_dbt()
    open_dashboards(args.no_browser)
    print_summary()


if __name__ == "__main__":
    main()
