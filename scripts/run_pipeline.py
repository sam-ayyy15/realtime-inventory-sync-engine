"""One-click orchestrator for the full inventory sync pipeline.

Brings up every container, starts the two host-side processes (the
validator and the Spark streaming job, both run on the host rather than
fully inside Docker for the Windows-compatibility reasons documented in
docs/ARCHITECTURE.md / docs/TROUBLESHOOTING.md), loads the synthetic demo
dataset, and prints a live progress + results summary -- so the whole
thing runs end to end from a single command with no manual docker exec /
curl steps. Idempotent: safe to re-run while things are already up.

By default every run starts from a clean demo state (topics, hot tier,
Redis and Spark checkpoints reset - not the Docker volumes themselves), so
the report's numbers are the same every time you run it. Data is a real
retail trading day (UCI Online Retail II, see scripts/prepare_real_data.py).

Usage:
    python scripts/run_pipeline.py                 # full demo, opens the HTML report
    python scripts/run_pipeline.py --with-airflow  # also start Airflow (needs ~1GB more RAM)
    python scripts/run_pipeline.py --keep-data     # don't reset demo state first
    python scripts/run_pipeline.py --dataset synthetic   # old generated dataset
    python scripts/run_pipeline.py --down          # tear everything down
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

REPORT_PATH = ROOT / "reports" / "pipeline_report.html"
LOAD_RUN_FILE = RUN_DIR / "last_load.json"
TESTS_FILE = RUN_DIR / "tests.json"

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
            # line_buffering: when stdout is a file or pipe (start.bat | tee,
            # CI logs) Python block-buffers it, so this script's own lines
            # used to appear *after* the output of the subprocesses it ran.
            stream.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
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
    title = "REAL-TIME INVENTORY SYNC ENGINE  ·  "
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


def pg_env() -> dict[str, str]:
    """Postgres settings from .env (falls back to docker-compose's defaults)."""
    try:
        from dotenv import dotenv_values

        values = dotenv_values(ROOT / ".env")
    except ImportError:
        values = {}
    return {
        "user": values.get("POSTGRES_USER") or os.environ.get("POSTGRES_USER", "postgres"),
        "db": values.get("POSTGRES_DB") or os.environ.get("POSTGRES_DB", "inventory"),
    }


# Host ports docker-compose.yml publishes, and which service owns each.
PORTS = {
    19092: "Redpanda (Kafka)",
    5432: "Postgres",
    6379: "Redis",
    8000: "validator metrics (host process)",
    8001: "API",
    9000: "MinIO",
    9001: "MinIO console",
    9090: "Prometheus",
    9187: "postgres-exporter",
    3000: "Grafana",
}
AIRFLOW_PORT = 8080


def _port_in_use(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.5)
        return sock.connect_ex(("127.0.0.1", port)) == 0


def preflight(with_airflow: bool) -> None:
    """Fails fast, with the exact culprit, on the two things that broke this
    project on a real 8GB laptop: another Docker project holding one of our
    host ports (docker compose then aborts half-way with a cryptic
    "port is already allocated"), and too little memory in Docker's VM
    (containers get OOM-killed or the whole WSL VM starts swapping)."""
    step("Pre-flight checks (ports and memory)")
    ports = dict(PORTS)
    if with_airflow:
        ports[AIRFLOW_PORT] = "Airflow"
    conflicts = []
    for port, owner in ports.items():
        if not _port_in_use(port):
            continue
        holder = run(["docker", "ps", "--filter", f"publish={port}", "--format", "{{.Names}}"]).stdout.split()
        if any(name.startswith("inventory-") for name in holder):
            continue  # ours, from a previous run - compose will reuse it
        if port == 8000 and validator_running():
            continue
        conflicts.append((port, owner, holder))
    if conflicts:
        for port, owner, holder in conflicts:
            who = f"container {', '.join(holder)}" if holder else "a non-Docker program"
            fail(f"Port {port} ({owner}) is already used by {who}.")
        others = sorted({h for _, _, hs in conflicts for h in hs})
        if others:
            fail(f"Stop it first, e.g.: docker stop {' '.join(others)}")
            fail("(If it has restart=always, it will come back each time Docker Desktop starts.)")
        sys.exit(1)
    info("All required host ports are free.")

    mem = run(["docker", "info", "--format", "{{.MemTotal}}"]).stdout.strip()
    if mem.isdigit():
        gb = int(mem) / 1024**3
        others = [n for n in run(["docker", "ps", "--format", "{{.Names}}"]).stdout.split() if not n.startswith("inventory-")]
        need = 4.4 if with_airflow else 3.3
        if others:
            warn(f"Other containers are running and share Docker's memory: {', '.join(others)}")
        if gb < need:
            warn(
                f"Docker has {gb:.1f}GB of RAM; this stack wants ~{need}GB"
                + ("" if with_airflow else " (Airflow already left out)")
                + ". If containers get killed, give WSL more memory: add [wsl2] memory=5GB "
                "to %UserProfile%\\.wslconfig, then run `wsl --shutdown` and restart Docker Desktop."
            )
        else:
            info(f"Docker has {gb:.1f}GB of RAM - enough for this stack (~{need}GB).")


def compose_cmd(with_airflow: bool) -> list[str]:
    # Airflow sits behind a compose profile: it only runs the daily tiering
    # DAG, and at ~1GB it's the single largest container - too much to keep
    # running by default on an 8GB laptop just for the streaming demo.
    return ["docker", "compose"] + (["--profile", "tiering"] if with_airflow else [])


def compose_up(with_airflow: bool) -> None:
    step("Starting containers (docker compose up -d) -- first run also builds the API image")
    result = subprocess.run(compose_cmd(with_airflow) + ["up", "-d", "--build"], cwd=ROOT)
    if result.returncode != 0:
        fail("docker compose up failed -- see output above.")
        sys.exit(1)


def container_health(name: str) -> str:
    result = run(["docker", "inspect", "--format", "{{.State.Health.Status}}", name])
    return result.stdout.strip() if result.returncode == 0 else "missing"


def topic_config() -> dict:
    import yaml

    return yaml.safe_load((ROOT / "kafka" / "topic-config.yml").read_text())["topics"]


def ensure_topics() -> None:
    # Spark's Kafka source subscribing to a not-yet-existent topic doesn't
    # recover - confirmed live: it logs one "unknown topic or partition"
    # warning and then hangs forever. Creating topics up front removes the
    # race instead of hoping broker auto-creation wins it.
    step("Creating Kafka topics on Redpanda (kafka/topic-config.yml)")
    for name, spec in topic_config().items():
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


def apply_schema() -> None:
    """postgres/schema.sql only runs automatically when the Postgres volume
    is first created, so tables added later (demand_baseline) never reached
    an existing volume. Every statement is IF NOT EXISTS - safe every run."""
    env = pg_env()
    result = subprocess.run(
        ["docker", "exec", "-i", "inventory-postgres", "psql", "-q", "-v", "ON_ERROR_STOP=1",
         "-U", env["user"], "-d", env["db"]],
        input=(ROOT / "postgres" / "schema.sql").read_text(),
        capture_output=True, text=True, cwd=ROOT,
    )
    if result.returncode == 0:
        info("Hot-tier schema is up to date (postgres/schema.sql applied).")
    else:
        fail(f"Applying postgres/schema.sql failed: {result.stderr.strip()}")
        sys.exit(1)


def wait_for_healthy_containers(timeout: int = 120) -> None:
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
    for candidate in (ROOT / ".venv" / "Scripts" / "python.exe", ROOT / ".venv" / "bin" / "python"):
        if candidate.exists():
            return str(candidate)
    return sys.executable


def validator_running() -> bool:
    if not VALIDATOR_PID_FILE.exists():
        return False
    pid = int(VALIDATOR_PID_FILE.read_text().strip())
    if sys.platform == "win32":
        check = subprocess.run(["tasklist", "/FI", f"PID eq {pid}"], capture_output=True, text=True)
        return str(pid) in check.stdout
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def stop_validator() -> None:
    if not VALIDATOR_PID_FILE.exists():
        return
    pid = VALIDATOR_PID_FILE.read_text().strip()
    if sys.platform == "win32":
        subprocess.run(["taskkill", "/PID", pid, "/F"], capture_output=True)
    else:
        subprocess.run(["kill", pid], capture_output=True)
    VALIDATOR_PID_FILE.unlink()
    info(f"Stopped validator (pid {pid}).")


def start_validator() -> None:
    step("Starting the validator service (schema check -> Great Expectations -> Redis dedup)")
    RUN_DIR.mkdir(exist_ok=True)
    if validator_running():
        info("Validator is already running.")
        return

    log = open(VALIDATOR_LOG_FILE, "w")
    creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
    proc = subprocess.Popen(
        # -u: unbuffered, so .run/validator.log shows lines as they happen.
        [venv_python(), "-u", "-m", "validation.validator_service"],
        cwd=ROOT,
        stdout=log,
        stderr=subprocess.STDOUT,
        creationflags=creationflags,
    )
    VALIDATOR_PID_FILE.write_text(str(proc.pid))
    time.sleep(4)
    if proc.poll() is not None:
        fail(f"Validator exited immediately (code {proc.returncode}). Last log lines:")
        for line in VALIDATOR_LOG_FILE.read_text(errors="replace").splitlines()[-15:]:
            info(line)
        sys.exit(1)
    info(f"Validator started (pid {proc.pid}, logging to {VALIDATOR_LOG_FILE.relative_to(ROOT)}).")


def spark_job_running() -> bool:
    result = run(["docker", "exec", "inventory-spark", "bash", "-c", "pgrep -f SparkSubmit"])
    return result.returncode == 0 and result.stdout.strip() != ""


def stop_spark_job() -> None:
    run(["docker", "exec", "inventory-spark", "bash", "-c", "pkill -f SparkSubmit"])
    for _ in range(15):
        if not spark_job_running():
            return
        time.sleep(1)


def reset_demo_state() -> None:
    """Clean slate for a reproducible demo: same input -> same report.

    Resets the *data* (topics, hot-tier tables, Redis keys, Spark
    checkpoints, the validator's consumer-group offsets) but not the Docker
    volumes, so cached Spark jars and Grafana/Airflow setup survive. Order
    matters: both consumers are stopped first, so nothing is mid-write
    while its source or sink is being emptied.
    """
    step("Resetting demo state (topics, hot tier, dedup cache, Spark checkpoints)")
    stop_validator()
    stop_spark_job()
    for name in topic_config():
        run(["docker", "exec", "inventory-redpanda", "rpk", "topic", "delete", name])
    run(["docker", "exec", "inventory-redpanda", "rpk", "group", "delete", "inventory-validator"])
    env = pg_env()
    truncate = run(
        ["docker", "exec", "inventory-postgres", "psql", "-q", "-U", env["user"], "-d", env["db"], "-c",
         "TRUNCATE inventory_events, inventory_current, inventory_window_aggregates, "
         "inventory_anomalies, demand_baseline"]
    )
    if truncate.returncode != 0:
        fail(f"Could not reset Postgres tables: {truncate.stderr.strip()}")
        sys.exit(1)
    run(["docker", "exec", "inventory-redis", "redis-cli", "FLUSHALL"])
    run(["docker", "exec", "inventory-spark", "rm", "-rf", "/tmp/spark-checkpoints"])
    info("Demo state reset: empty topics, empty hot tier, empty dedup cache, fresh Spark checkpoints.")


def wait_for_psycopg2_in_spark(timeout: int = 90) -> bool:
    # docker-compose.yml's spark service pip-installs psycopg2-binary on
    # every container start (the base image doesn't ship it). Submitting
    # before that finishes kills the job with ModuleNotFoundError.
    deadline = time.time() + timeout
    while time.time() < deadline:
        result = run(["docker", "exec", "inventory-spark", "python3", "-c", "import psycopg2"])
        if result.returncode == 0:
            return True
        time.sleep(2)
    return False


def start_spark_job(timeout: int = 120) -> None:
    step("Submitting the Spark Structured Streaming job inside the spark container")
    if spark_job_running():
        info("Spark streaming job is already running.")
        return

    if not wait_for_psycopg2_in_spark():
        fail("psycopg2 still isn't installed in the spark container -- check `docker logs inventory-spark`.")
        sys.exit(1)

    subprocess.run(["docker", "exec", "-d", "inventory-spark", "bash", "-c", SPARK_SUBMIT_CMD], cwd=ROOT)
    info("Submitted. First run downloads Kafka/Postgres connector jars (cached afterward) -- can take ~60s.")
    deadline = time.time() + timeout
    while time.time() < deadline:
        log = run(["docker", "exec", "inventory-spark", "bash", "-c", f"cat {SPARK_LOG_PATH} 2>/dev/null"]).stdout
        # Wait for the streaming queries to actually start, not just the JVM:
        # loading data before the queries subscribe is fine (they read from
        # earliest), but a job that dies during startup should be reported now.
        if spark_job_running() and "streaming queries started" in log:
            info("Spark job is up and its streaming queries have started.")
            return
        if not spark_job_running() and "Traceback" in log:
            break
        time.sleep(5)
        progress_dot()
    print()
    if spark_job_running():
        warn("Spark job is alive but hasn't logged its queries starting yet -- continuing.")
        return
    fail("Spark job didn't start. Last lines of its log:")
    log_tail = run(["docker", "exec", "inventory-spark", "bash", "-c", f"tail -n 25 {SPARK_LOG_PATH} 2>/dev/null"])
    for line in log_tail.stdout.splitlines():
        info(line)
    sys.exit(1)


def load_dataset(dataset: str) -> None:
    if dataset == "real":
        step("Replaying a real retail trading day (UCI Online Retail II, 9 Dec 2011) into Kafka")
        result = subprocess.run([venv_python(), "-u", "scripts/load_real_data.py"], cwd=ROOT)
    else:
        step("Loading the synthetic demo dataset into Kafka")
        result = subprocess.run(
            [venv_python(), "-u", "scripts/load_sample_data.py", "--events-per-second", "0"], cwd=ROOT
        )
    if result.returncode != 0:
        fail("Loading data failed -- check that Redpanda (localhost:19092) and Postgres are reachable.")
        sys.exit(1)


def _validator_metric(name: str) -> float:
    try:
        with urlopen("http://localhost:8000/metrics", timeout=5) as resp:
            text = resp.read().decode()
    except (URLError, OSError):
        return 0.0
    total = 0.0
    for line in text.splitlines():
        if line.startswith(name) and not line.startswith("#"):
            total += float(line.rsplit(" ", 1)[1])
    return total


def wait_for_validator_drain(timeout: int = 300) -> None:
    """Waits until the validator has handled every raw event of this run.

    Why Spark is started only *after* this (a replay-specific step): Spark's
    global watermark is the minimum over the inputs that have produced
    data so far - an input with no data yet is simply ignored. A replay
    pushes 4 hours of orders into order.placed instantly, while their
    fulfilments reach the validated topic a few seconds later via the
    validator. If Spark's first micro-batch saw only the orders, the
    watermark would jump ~4 hours ahead and every fulfilment would then be
    dropped as "late", flagging almost every order as unfulfilled. Starting
    Spark once both topics are populated makes its first batch contain both
    streams. In live operation both topics advance together in real time,
    so this never arises.
    """
    step("Waiting for the validator to finish validating this run's events")
    sent = json.loads(LOAD_RUN_FILE.read_text())["deltas_sent"] if LOAD_RUN_FILE.exists() else 0
    deadline = time.time() + timeout
    last_print = 0.0
    handled = 0.0
    while time.time() < deadline:
        # Garbage that isn't even JSON is routed to the DLQ before it's
        # counted as "processed", so add those back in.
        handled = _validator_metric("validator_events_processed_total") + _validator_metric(
            'validator_events_dlq_total{reason="invalid_json"}'
        )
        if handled >= sent:
            info(f"Validator handled all {int(handled):,} events.")
            return
        if time.time() - last_print >= 10:
            info(f"validator: {int(handled):,}/{sent:,} events handled")
            last_print = time.time()
        if not validator_running():
            fail("The validator process died -- see .run/validator.log")
            sys.exit(1)
        time.sleep(2)
    warn(f"Validator handled {int(handled):,}/{sent:,} events before timing out -- continuing.")


def http_get_json(url: str, timeout: int = 5):
    with urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read())


def _pg_scalar(sql: str) -> int | None:
    env = pg_env()
    result = run(["docker", "exec", "inventory-postgres", "psql", "-At", "-U", env["user"], "-d", env["db"], "-c", sql])
    try:
        return int(result.stdout.strip())
    except ValueError:
        return None


def wait_for_run_to_finish(timeout: int = 420) -> bool:
    """Waits until THIS run's data has been fully processed.

    The old check ("is the pipeline fresh?") passed the moment the first
    micro-batch landed, then printed results while most of the data was
    still in flight - and showed anomalies left over from earlier runs.
    This counts this run's own rows (every id carries the run's nonce) and
    waits for the stream join to finish declaring unfulfilled orders,
    which only happens once the event-time watermark has moved past them.
    """
    step("Waiting for the pipeline to process this run's data")
    load = json.loads(LOAD_RUN_FILE.read_text())
    manifest = json.loads((ROOT / "sample_data" / "real" / "manifest.json").read_text())
    expected_rows = manifest["expected"]["deltas_reaching_hot_tier"]
    expected_unfulfilled = len(manifest["expected"]["unfulfilled_order_ids"])
    nonce, started = load["nonce"], load["started_at"]

    deadline = time.time() + timeout
    last_print = 0.0
    rows = unfulfilled = 0
    stable_since = None
    while time.time() < deadline:
        rows = _pg_scalar(
            f"SELECT count(*) FROM inventory_events WHERE idempotency_key LIKE '%:{nonce}' AND warehouse_id <> 'WH-SYSTEM'"
        ) or 0
        new_unfulfilled = _pg_scalar(
            f"SELECT count(*) FROM inventory_anomalies WHERE anomaly_type = 'unfulfilled_order' AND detected_at >= '{started}'"
        ) or 0
        if new_unfulfilled != unfulfilled:
            stable_since = time.time()
        unfulfilled = new_unfulfilled
        if time.time() - last_print >= 10:
            info(f"hot tier: {rows:,}/{expected_rows:,} events  |  unfulfilled orders flagged: {unfulfilled}/{expected_unfulfilled}")
            last_print = time.time()
        if rows >= expected_rows and (
            unfulfilled >= expected_unfulfilled or (stable_since and time.time() - stable_since > 45)
        ):
            info(f"Done: {rows:,} events in the hot tier, {unfulfilled} unfulfilled orders flagged.")
            return True
        if not spark_job_running():
            fail("The Spark streaming job died -- last lines of its log:")
            log_tail = run(["docker", "exec", "inventory-spark", "bash", "-c", f"tail -n 25 {SPARK_LOG_PATH} 2>/dev/null"])
            for line in log_tail.stdout.splitlines():
                info(line)
            return False
        time.sleep(3)
    warn(f"Timed out after {timeout}s ({rows:,}/{expected_rows:,} events) -- the report will show what's missing.")
    return False


def wait_for_fresh_pipeline(timeout: int = 240) -> None:
    """Synthetic-dataset mode only: there's no manifest to count against."""
    step("Waiting for the pipeline to report fresh data (polling /quality/status)")
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if http_get_json(f"{API_BASE}/quality/status").get("is_fresh"):
                time.sleep(30)  # let the rest of the small dataset drain
                info("Pipeline is fresh.")
                return
        except (URLError, OSError):
            pass
        time.sleep(5)
    warn("Pipeline didn't report fresh in time.")


def run_tests() -> None:
    step("Running the pytest suite (infra-independent)")
    result = subprocess.run(
        [venv_python(), "-m", "pytest", "tests/", "-q", "-p", "no:cacheprovider"],
        cwd=ROOT, capture_output=True, text=True,
    )
    lines = [ln for ln in result.stdout.splitlines() if ln.strip()]
    summary = next((ln.strip("= ") for ln in reversed(lines) if " passed" in ln or " failed" in ln), "no summary")
    RUN_DIR.mkdir(exist_ok=True)
    TESTS_FILE.write_text(json.dumps({"passed": result.returncode == 0, "summary": summary}))
    if result.returncode == 0:
        info(f"All tests passed ({summary}).")
    else:
        print(result.stdout[-3000:])
        fail(f"Some tests failed ({summary}).")


def run_dbt() -> None:
    step("Running dbt models + tests against the hot tier")
    dbt_exe = ROOT / ".venv" / "Scripts" / "dbt.exe"
    dbt_cmd = str(dbt_exe) if dbt_exe.exists() else "dbt"
    # --project-dir/--profiles-dir are subcommand-level options in dbt's CLI.
    dir_args = ["--project-dir", "dbt", "--profiles-dir", "dbt", "--quiet"]
    for command in ("run", "test"):
        result = subprocess.run([dbt_cmd, command] + dir_args, cwd=ROOT, capture_output=True, text=True)
        if result.returncode != 0:
            print(result.stdout[-2000:])
            fail(f"dbt {command} failed -- see output above.")
            return
    info("dbt models built and all dbt data tests passed.")


def generate_report(no_browser: bool) -> None:
    step("Checking results against expectations and writing the HTML report")
    subprocess.run([venv_python(), "-u", "scripts/generate_report.py"], cwd=ROOT)
    if REPORT_PATH.exists():
        info(f"Report: {REPORT_PATH}")
        if not no_browser:
            webbrowser.open(REPORT_PATH.resolve().as_uri())


def print_summary(with_airflow: bool) -> None:
    step("Everything is running")
    info(f"Run report:     {REPORT_PATH.relative_to(ROOT)}  (open in any browser, works offline)")
    info("API docs:       http://localhost:8001/docs  (answers 503 once data is >120s old - that's the freshness gate)")
    info(f"Grafana:        {GRAFANA_URL}  (admin/admin)")
    info("Prometheus:     http://localhost:9090/alerts")
    if with_airflow:
        info("Airflow:        http://localhost:8080  (trigger inventory_storage_tiering to test tiering)")
    info("Validator log:  .run/validator.log")
    info("Stop:            python scripts/run_pipeline.py --down")


def teardown(wipe: bool) -> None:
    step("Stopping the validator")
    if VALIDATOR_PID_FILE.exists():
        stop_validator()
    else:
        info("Validator wasn't running (no pid file).")

    step("Stopping the Spark streaming job")
    run(["docker", "exec", "inventory-spark", "bash", "-c", "pkill -f SparkSubmit"])

    step("Stopping containers (docker compose down)")
    subprocess.run(compose_cmd(True) + ["down"] + (["-v"] if wipe else []), cwd=ROOT)
    if wipe:
        info("Done. Data volumes were wiped (Postgres, MinIO, Redpanda, Grafana, Airflow) -- next run starts clean.")
    else:
        info("Done. Data volumes were kept; use --wipe to also clear them.")


def main() -> None:
    _setup_terminal()
    _banner()

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--down", action="store_true", help="Tear down everything started by this script.")
    parser.add_argument("--wipe", action="store_true", help="With --down, also wipe all data volumes (destructive).")
    parser.add_argument("--dataset", choices=["real", "synthetic"], default="real", help="Which demo data to load.")
    parser.add_argument("--keep-data", action="store_true", help="Don't reset demo state before loading.")
    parser.add_argument("--with-airflow", action="store_true", help="Also start Airflow (storage tiering DAG).")
    parser.add_argument("--no-browser", action="store_true", help="Don't open the report in a browser.")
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
    preflight(args.with_airflow)
    compose_up(args.with_airflow)
    wait_for_healthy_containers()
    apply_schema()
    if not args.keep_data:
        reset_demo_state()
    ensure_topics()
    start_validator()
    load_dataset(args.dataset)
    if args.dataset == "real":
        wait_for_validator_drain()
    start_spark_job()
    if args.dataset == "real":
        wait_for_run_to_finish()
        generate_report(args.no_browser)
    else:
        wait_for_fresh_pipeline()
    if not args.skip_dbt:
        run_dbt()
    print_summary(args.with_airflow)


if __name__ == "__main__":
    main()
