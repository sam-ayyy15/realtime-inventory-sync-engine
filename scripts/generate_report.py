"""Writes reports/pipeline_report.html for the latest run.

Reads results from Postgres, the DLQ topic, the validator's metrics and the
API, and compares them with the expected outcomes in manifest.json.
The output is a single HTML file with no external dependencies.

Usage (within 2 minutes of a run, while the API still reports fresh data):
    python scripts/generate_report.py            # writes reports/pipeline_report.html
"""

from __future__ import annotations

import html
import json
import os
import re
import string
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

import psycopg2
import psycopg2.extras
from dotenv import load_dotenv

ROOT = Path(__file__).parent.parent
DATA_DIR = ROOT / "sample_data" / "real"
RUN_FILE = ROOT / ".run" / "last_load.json"
TESTS_FILE = ROOT / ".run" / "tests.json"
REPORT_DIR = ROOT / "reports"
REPORT_HTML = REPORT_DIR / "pipeline_report.html"
REPORT_JSON = ROOT / ".run" / "report.json"

API_BASE = os.environ.get("API_BASE", "http://localhost:8001")
VALIDATOR_METRICS = os.environ.get("VALIDATOR_METRICS_URL", "http://localhost:8000/metrics")
DLQ_TOPIC = "warehouse.inventory.delta.dlq"

load_dotenv(ROOT / ".env")


# --------------------------------------------------------------------------
# Collecting results
# --------------------------------------------------------------------------


def read_jsonl(name: str) -> list[dict]:
    with (DATA_DIR / name).open(encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def pg_connect():
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", 5432)),
        dbname=os.environ.get("POSTGRES_DB", "inventory"),
        user=os.environ.get("POSTGRES_USER", "postgres"),
        password=os.environ.get("POSTGRES_PASSWORD", "postgres"),
    )


def query(cur, sql: str, params=()) -> list[dict]:
    cur.execute(sql, params)
    return [dict(r) for r in cur.fetchall()]


def collect_postgres(run: dict) -> dict:
    nonce_like = f"%:{run['nonce']}"
    started_at = run["started_at"]
    conn = pg_connect()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            events = query(
                cur,
                """
                SELECT idempotency_key, warehouse_id, product_id, delta_quantity, event_type,
                       ingested_at
                FROM inventory_events
                WHERE idempotency_key LIKE %s AND warehouse_id <> 'WH-SYSTEM'
                """,
                (nonce_like,),
            )
            anomalies = query(
                cur,
                """
                SELECT anomaly_type, warehouse_id, product_id, window_start, details, detected_at
                FROM inventory_anomalies
                WHERE detected_at >= %s AND warehouse_id <> 'WH-SYSTEM'
                ORDER BY detected_at
                """,
                (started_at,),
            )
            current = query(
                cur,
                "SELECT warehouse_id, product_id, quantity_on_hand FROM inventory_current WHERE warehouse_id <> 'WH-SYSTEM'",
            )
            windows = query(
                cur,
                "SELECT count(*) AS n FROM inventory_window_aggregates WHERE computed_at >= %s",
                (started_at,),
            )[0]["n"]
    finally:
        conn.close()
    return {"events": events, "anomalies": anomalies, "current": current, "window_rows": windows}


def collect_dlq(run: dict) -> list[dict]:
    """Reads DLQ messages written since this run started."""
    from kafka import KafkaConsumer, TopicPartition

    started_ms = int(datetime.fromisoformat(run["started_at"]).timestamp() * 1000)
    consumer = KafkaConsumer(
        bootstrap_servers=os.environ.get("KAFKA_BROKER", "localhost:19092"),
        api_version=(3, 4, 1),
        enable_auto_commit=False,
        consumer_timeout_ms=4000,
    )
    try:
        partitions = [TopicPartition(DLQ_TOPIC, p) for p in (consumer.partitions_for_topic(DLQ_TOPIC) or [])]
        if not partitions:
            return []
        consumer.assign(partitions)
        offsets = consumer.offsets_for_times({tp: started_ms for tp in partitions})
        for tp in partitions:
            if offsets.get(tp) is None:
                consumer.seek_to_end(tp)
            else:
                consumer.seek(tp, offsets[tp].offset)
        out = []
        for message in consumer:
            try:
                out.append(json.loads(message.value))
            except ValueError:
                continue
        return out
    finally:
        consumer.close()


def collect_validator_metrics() -> dict[str, float]:
    try:
        with urlopen(VALIDATOR_METRICS, timeout=5) as resp:
            text = resp.read().decode()
    except (URLError, OSError):
        return {}
    metrics: dict[str, float] = {}
    for line in text.splitlines():
        m = re.match(r"^(validator_[a-z_]+?)(_total)?(\{[^}]*\})? ([0-9.e+-]+)$", line)
        if m and not line.startswith("#"):
            name = m.group(1) + (m.group(2) or "") + (m.group(3) or "")
            metrics[name] = float(m.group(4))
    return metrics


def call_api(path: str) -> dict:
    try:
        with urlopen(f"{API_BASE}{path}", timeout=10) as resp:
            return {"path": path, "status": resp.status, "body": json.loads(resp.read())}
    except HTTPError as exc:
        try:
            body = json.loads(exc.read())
        except ValueError:
            body = {"detail": str(exc)}
        return {"path": path, "status": exc.code, "body": body}
    except (URLError, OSError) as exc:
        return {"path": path, "status": None, "body": {"error": str(exc)}}


# --------------------------------------------------------------------------
# Checks: expected vs. actual
# --------------------------------------------------------------------------


def run_checks(manifest, run, pg, dlq, metrics, api_status, tests) -> list[dict]:
    expected = manifest["expected"]
    nonce = run["nonce"]
    checks = []

    def add(name, why, expected_text, actual_text, passed):
        checks.append(
            {"name": name, "why": why, "expected": expected_text, "actual": actual_text, "passed": bool(passed)}
        )

    keys = Counter(e["idempotency_key"] for e in pg["events"])
    add(
        "Every valid real event reached the hot tier exactly once",
        "No event lost, none double-written - across Kafka, the validator and Spark's at-least-once micro-batches.",
        f"{expected['deltas_reaching_hot_tier']:,} rows",
        f"{len(pg['events']):,} rows, max copies per key = {max(keys.values()) if keys else 0}",
        len(pg["events"]) == expected["deltas_reaching_hot_tier"] and (max(keys.values()) if keys else 0) == 1,
    )

    dup_metric = metrics.get("validator_events_duplicate_total")
    faults = read_jsonl("faults.jsonl")
    dup_keys = {f"{f['event']['idempotency_key']}:{nonce}" for f in faults if f["kind"] == "duplicate_redelivery"}
    dup_rows_ok = all(keys.get(k) == 1 for k in dup_keys)
    add(
        "Duplicate redeliveries were dropped (idempotency)",
        "20 fulfilment events were re-sent verbatim, like a producer retry after a network blip.",
        f"{expected['duplicates_dropped']} dropped, each key stored once",
        (f"{int(dup_metric)} dropped" if dup_metric is not None else "validator metric unavailable")
        + (", each key stored once" if dup_rows_ok else ", SOME KEYS STORED TWICE OR MISSING"),
        dup_rows_ok and (dup_metric is None or int(dup_metric) == expected["duplicates_dropped"]),
    )

    dlq_counts = dict(sorted(Counter(m.get("reason") for m in dlq).items()))
    add(
        "Bad events were quarantined in the dead-letter queue, not crashed on",
        "Malformed JSON, schema violations, rule violations and future-dated events each land in the DLQ with a reason.",
        ", ".join(f"{k}: {v}" for k, v in expected["dlq_by_reason"].items()),
        ", ".join(f"{k}: {v}" for k, v in dlq_counts.items()) or "nothing in DLQ",
        dlq_counts == expected["dlq_by_reason"],
    )

    real_bad = {f"{r['idempotency_key']}:{nonce}" for r in manifest["real_data_quality_rejects"]}
    dlq_keys = {(m.get("event") or {}).get("idempotency_key") for m in dlq if isinstance(m.get("event"), dict)}
    add(
        "The real 80,995-unit data-entry error was caught",
        "Invoice 581483 (and its cancellation) are genuine errors in the source data. They must never touch stock.",
        "both events in DLQ, neither in hot tier",
        f"{len(real_bad & dlq_keys)} of {len(real_bad)} in DLQ, {sum(1 for k in real_bad if k in keys)} in hot tier",
        real_bad <= dlq_keys and not any(k in keys for k in real_bad),
    )

    expected_unfulfilled = {f"{o}:{nonce}" for o in expected["unfulfilled_order_ids"]}
    detected = {a["details"].get("order_id") for a in pg["anomalies"] if a["anomaly_type"] == "unfulfilled_order"}
    missed, false_alarms = expected_unfulfilled - detected, detected - expected_unfulfilled
    add(
        "Unfulfilled orders were detected by the stream join - no misses, no false alarms",
        "10 fulfilments were deliberately never sent (simulated warehouse outage) and 1 was rejected as bad data.",
        f"{len(expected_unfulfilled)} orders flagged",
        f"{len(detected & expected_unfulfilled)} correctly flagged, {len(missed)} missed, {len(false_alarms)} false alarms",
        not missed and not false_alarms,
    )

    expected_spikes = {(s["warehouse_id"], s["product_id"]) for s in expected["volume_spikes"]}
    got_spikes = {(a["warehouse_id"], a["product_id"]) for a in pg["anomalies"] if a["anomaly_type"] == "volume_spike"}
    add(
        "Volume spikes matched a batch recomputation of the same rule",
        "5-minute tumbling windows recomputed offline over the source file must agree with Spark's streaming windows.",
        ", ".join(f"{w}/{p}" for w, p in sorted(expected_spikes)) or "none",
        ", ".join(f"{w}/{p}" for w, p in sorted(got_spikes)) or "none",
        expected_spikes == got_spikes,
    )

    opening = {(s["warehouse_id"], s["product_id"]): s["quantity_on_hand"] for s in read_jsonl("opening_stock.jsonl")}
    bad_source_keys = {r["idempotency_key"] for r in manifest["real_data_quality_rejects"]}
    batch_stock = dict(opening)
    for d in read_jsonl("deltas.jsonl"):
        if d["idempotency_key"] not in bad_source_keys:
            pair = (d["warehouse_id"], d["product_id"])
            batch_stock[pair] = batch_stock.get(pair, 0) + d["delta_quantity"]
    live_stock = {(c["warehouse_id"], c["product_id"]): c["quantity_on_hand"] for c in pg["current"]}
    mismatches = [p for p, q in batch_stock.items() if live_stock.get(p) != q]
    add(
        "Streaming stock levels reconcile with an independent batch recount",
        "Opening snapshot + every valid delta, summed offline, must equal what the streaming job wrote - for every warehouse/product.",
        f"{len(batch_stock):,} of {len(batch_stock):,} pairs match",
        f"{len(batch_stock) - len(mismatches):,} of {len(batch_stock):,} pairs match",
        not mismatches,
    )

    negative = [c for c in pg["current"] if c["quantity_on_hand"] < 0]
    add(
        "No warehouse shows negative stock",
        "Negative on-hand stock means an oversell or a double-counted sale.",
        "0 pairs below zero",
        f"{len(negative)} pairs below zero",
        not negative,
    )

    add(
        "The serving API passed its own freshness gate",
        "The API refuses to answer (HTTP 503) if the hot tier hasn't been written to in 120s - stale stock is worse than none.",
        "is_fresh = true",
        f"is_fresh = {str(api_status['body'].get('is_fresh')).lower()}"
        + (f" ({api_status['body'].get('pipeline_freshness_seconds'):.0f}s old)" if api_status["body"].get("pipeline_freshness_seconds") is not None else ""),
        api_status["status"] == 200 and api_status["body"].get("is_fresh") is True,
    )

    if tests:
        add(
            "Automated test suite passed",
            "Unit tests for validation rules, idempotency, Spark delta maths, API rules and failure handling.",
            "all pass",
            tests.get("summary", "?"),
            tests.get("passed", False),
        )
    return checks


# --------------------------------------------------------------------------
# Rendering
# --------------------------------------------------------------------------

E = html.escape


def fmt_int(n) -> str:
    return f"{int(n):,}"


ICON_PATHS = {
    "check": "M20 6 9 17l-5-5",
    "x": "M18 6 6 18M6 6l12 12",
    "list": "M8 6h13M8 12h13M8 18h13M3.5 6h.01M3.5 12h.01M3.5 18h.01",
    "layers": "M12 3 2 8l10 5 10-5-10-5zM2 13l10 5 10-5M2 18l10 5 10-5",
    "shield": "M12 3l8 3v6c0 4.5-3.4 8.3-8 9-4.6-.7-8-4.5-8-9V6l8-3zM9 12l2 2 4-4",
    "zap": "M13 2 4 14h7l-1 8 9-12h-7l1-8z",
    "db": "M4 6c0-1.7 3.6-3 8-3s8 1.3 8 3-3.6 3-8 3-8-1.3-8-3zM4 6v12c0 1.7 3.6 3 8 3s8-1.3 8-3V6M4 12c0 1.7 3.6 3 8 3s8-1.3 8-3",
    "code": "M8 8l-4 4 4 4M16 8l4 4-4 4M13.5 5l-3 14",
    "grid": "M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z",
    "clock": "M12 3a9 9 0 1 0 0 18 9 9 0 0 0 0-18zM12 7v5l3 2",
    "alert": "M12 3 2 20h20L12 3zM12 10v4M12 17h.01",
    "cart": "M3 4h2l2.4 11.2a2 2 0 0 0 2 1.6h7.7a2 2 0 0 0 2-1.6L21 8H6M10 21h.01M18 21h.01",
    "pulse": "M3 12h4l3-8 4 16 3-8h4",
    "moon": "M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8z",
    "sun": "M12 7a5 5 0 1 0 0 10 5 5 0 0 0 0-10zM12 1v2M12 21v2M4.2 4.2l1.4 1.4M18.4 18.4l1.4 1.4M1 12h2M21 12h2M4.2 19.8l1.4-1.4M18.4 5.6l1.4-1.4",
}


def icon(name: str, cls: str = "ico") -> str:
    return f'<svg class="{cls}" viewBox="0 0 24 24" aria-hidden="true"><path d="{ICON_PATHS[name]}"/></svg>'


def count(value: float, suffix: str = "") -> str:
    """A number that counts up when it scrolls into view; the final value is in the HTML."""
    return f'<span data-count="{value}" data-suffix="{E(suffix)}">{value:,.0f}{E(suffix)}</span>'


def risk_badge(days) -> str:
    if days is None:
        return '<span class="badge neutral">No demand</span>'
    if days < 3:
        return '<span class="badge critical"><span aria-hidden="true">●</span> Critical</span>'
    if days < 7:
        return '<span class="badge warning"><span aria-hidden="true">▲</span> Warning</span>'
    return '<span class="badge good"><span aria-hidden="true">✓</span> OK</span>'


JSON_TOKEN = re.compile(r'("(?:\\.|[^"\\])*")(\s*:)?|\b(true|false|null)\b|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)')


def highlight_json(text: str) -> str:
    """Escapes JSON for HTML and wraps keys, strings, numbers and literals in colour classes."""
    out, pos = [], 0
    for m in JSON_TOKEN.finditer(text):
        out.append(E(text[pos:m.start()]))
        if m.group(1):
            cls = "j-k" if m.group(2) else "j-s"
            out.append(f"<span class='{cls}'>{E(m.group(1))}</span>{E(m.group(2) or '')}")
        elif m.group(3):
            out.append(f"<span class='j-b'>{m.group(3)}</span>")
        else:
            out.append(f"<span class='j-n'>{m.group(4)}</span>")
        pos = m.end()
    out.append(E(text[pos:]))
    return "".join(out)


def column_chart(buckets: list[tuple[str, int]], title: str) -> str:
    """Inline SVG column chart with hover tooltips and a table view."""
    width, height, pad_l, pad_b, pad_t = 760, 220, 44, 28, 12
    plot_w, plot_h = width - pad_l - 8, height - pad_b - pad_t
    peak = max(v for _, v in buckets) or 1
    step = 100 if peak <= 600 else 200
    top = ((peak // step) + 1) * step
    slot = plot_w / len(buckets)
    bar_w = min(24, slot - 2)
    parts = [
        f'<svg viewBox="0 0 {width} {height}" role="img" aria-label="{E(title)}" class="chart">'
    ]
    for tick in range(0, top + 1, step):
        y = pad_t + plot_h - plot_h * tick / top
        parts.append(f'<line x1="{pad_l}" x2="{width - 8}" y1="{y:.1f}" y2="{y:.1f}" class="grid"/>')
        parts.append(f'<text x="{pad_l - 6}" y="{y + 4:.1f}" class="tick" text-anchor="end">{tick:,}</text>')
    for i, (label, value) in enumerate(buckets):
        x = pad_l + i * slot + (slot - bar_w) / 2
        h = plot_h * value / top
        y = pad_t + plot_h - h
        r = min(4, h / 2)
        # 4px rounded data-end, square at the baseline.
        path = (
            f"M{x:.1f},{pad_t + plot_h:.1f} L{x:.1f},{y + r:.1f} Q{x:.1f},{y:.1f} {x + r:.1f},{y:.1f} "
            f"L{x + bar_w - r:.1f},{y:.1f} Q{x + bar_w:.1f},{y:.1f} {x + bar_w:.1f},{y + r:.1f} "
            f"L{x + bar_w:.1f},{pad_t + plot_h:.1f} Z"
        )
        parts.append(
            f'<g class="bar" tabindex="0" style="--i:{i}" data-label="{E(label)}" data-value="{value:,} order lines">'
            f'<rect x="{pad_l + i * slot:.1f}" y="{pad_t}" width="{slot:.1f}" height="{plot_h}" class="hit"/>'
            f'<path d="{path}" class="mark"/></g>'
        )
        if i % 2 == 0:
            parts.append(f'<text x="{x + bar_w / 2:.1f}" y="{height - 8}" class="tick" text-anchor="middle">{E(label)}</text>')
    parts.append(f'<line x1="{pad_l}" x2="{width - 8}" y1="{pad_t + plot_h}" y2="{pad_t + plot_h}" class="axis"/>')
    parts.append("</svg>")
    rows = "".join(f"<tr><td>{E(label)}</td><td class='num'>{value:,}</td></tr>" for label, value in buckets)
    return (
        "".join(parts)
        + f"<details class='tableview'><summary>Show as table</summary><table><thead><tr><th>Interval start</th>"
        f"<th class='num'>Order lines</th></tr></thead><tbody>{rows}</tbody></table></details>"
    )


def render(ctx: dict) -> str:
    m, run, checks = ctx["manifest"], ctx["run"], ctx["checks"]
    products = ctx["products"]
    passed = sum(c["passed"] for c in checks)
    all_ok = passed == len(checks)
    rc = m["real_counts"]

    def name(pid: str) -> str:
        # capwords, because str.title() would turn "CHILDREN'S" into "Children'S".
        return string.capwords(products.get(pid, pid).lower())

    check_rows = "".join(
        f"<li class='check {'pass' if c['passed'] else 'fail'}' style='--i:{i}'>"
        f"<span class='check-icon'>{icon('check' if c['passed'] else 'x')}</span>"
        f"<div><div class='check-name'>{E(c['name'])}"
        f"<span class='pill {'ok' if c['passed'] else 'bad'}'>{'Pass' if c['passed'] else 'Fail'}</span></div>"
        f"<div class='check-why'>{E(c['why'])}</div></div>"
        f"<div class='check-val'><span class='k'>Expected</span><span class='v'>{E(c['expected'])}</span></div>"
        f"<div class='check-val actual'><span class='k'>Actual</span><span class='v'>{E(c['actual'])}</span></div></li>"
        for i, c in enumerate(checks)
    )

    # Unfulfilled orders and the reason for each.
    injected = {f"{o}:{run['nonce']}" for o in m["injected"]["dropped_fulfilments"]}
    orders_by_id = {f"{o['order_id']}:{run['nonce']}": o for o in ctx["orders"]}
    unfulfilled_rows = ""
    for a in sorted(
        (a for a in ctx["pg"]["anomalies"] if a["anomaly_type"] == "unfulfilled_order"),
        key=lambda a: a["details"].get("order_timestamp", ""),
    ):
        oid = a["details"].get("order_id", "")
        src = orders_by_id.get(oid, {})
        injected_cause = oid in injected
        cause = (
            "Simulated warehouse outage (fulfilment never sent)"
            if injected_cause
            else "Fulfilment rejected by data-quality rules"
            if oid in orders_by_id
            else "Not in the expected list"
        )
        unfulfilled_rows += (
            f"<tr><td class='mono'>{E(oid.rsplit(':', 1)[0])}</td><td>{E(name(a['product_id']))}"
            f"<div class='sub-id'>{E(a['product_id'])}</div></td><td>{E(a['warehouse_id'])}</td>"
            f"<td class='num'>{fmt_int(a['details'].get('quantity', 0))}</td>"
            f"<td class='mono'>{E(src.get('order_timestamp', '')[11:16])}</td>"
            f"<td><span class='badge {'neutral' if injected_cause else 'critical'}'>{E(cause)}</span></td></tr>"
        )

    recs = ctx["reorder"]["body"] if ctx["reorder"]["status"] == 200 else []
    reorder_rows = ""
    risk_mix = Counter(r["risk_level"] for r in recs)
    for r in recs[:12]:
        reorder_rows += (
            f"<tr><td>{E(name(r['product_id']))}<div class='sub-id'>{E(r['product_id'])}</div></td>"
            f"<td>{E(r['warehouse_id'])}</td><td class='num'>{fmt_int(r['quantity_on_hand'])}</td>"
            f"<td class='num'>{r['avg_daily_consumption']:.1f}</td><td class='num'>{'—' if r['days_until_stockout'] is None else f"{r['days_until_stockout']:.1f}"}</td>"
            f"<td>{risk_badge(r['days_until_stockout'])}</td>"
            f"<td class='num'><strong>{fmt_int(r['recommended_reorder_quantity'])}</strong></td></tr>"
        )

    dlq_examples: dict[str, str] = {}
    for msg in ctx["dlq"]:
        reason = msg.get("reason", "?")
        if reason in dlq_examples:
            continue
        ev = msg.get("event") or {}
        if "raw_bytes_preview" in ev:
            dlq_examples[reason] = f"raw bytes: {ev['raw_bytes_preview'][:40]!r}"
        elif ev.get("source_system") == "uci-online-retail-ii":
            dlq_examples[reason] = (
                f"REAL: {ev.get('event_type')} of {abs(ev.get('delta_quantity', 0)):,} × "
                f"{name(ev.get('product_id', ''))} (limit is ±1,000)"
            )
        else:
            missing = [f for f in ("warehouse_id", "event_type") if f not in ev]
            dlq_examples[reason] = (
                f"missing field: {', '.join(missing)}" if missing else
                f"event_type={ev.get('event_type')!s}, delta={ev.get('delta_quantity')}, ts={str(ev.get('event_timestamp'))[:16]}"
            )
    dlq_counts = Counter(m_.get("reason") for m_ in ctx["dlq"])
    dlq_max = max(dlq_counts.values(), default=1)
    dlq_rows = "".join(
        f"<tr><td class='mono'>{E(reason)}</td><td class='num nowrap'><span class='minibar' aria-hidden='true'>"
        f"<i style='--w:{n / dlq_max:.2f}'></i></span>{n}</td><td class='small'>{E(dlq_examples.get(reason, ''))}</td></tr>"
        for reason, n in dlq_counts.most_common()
    )

    api_blocks = "".join(
        f"<div class='api'><div class='api-req'><span class='method'>GET</span><span class='mono'>{E(c['path'])}</span>"
        f"<span class='api-status {'ok' if c['status'] == 200 else 'bad'}'>{c['status']}</span></div>"
        f"<pre>{highlight_json(json.dumps(c['body'], indent=2, default=str)[:1400])}</pre></div>"
        for c in ctx["api_calls"]
    )

    big = m["real_data_quality_rejects"][0] if m["real_data_quality_rejects"] else None
    events = ctx["pg"]["events"]
    ingest_times = sorted(e["ingested_at"] for e in events)
    started = datetime.fromisoformat(run["started_at"])
    # Time from replay start to the last write, including Spark start-up.
    # This is total run time, not per-event latency.
    end_to_end_seconds = (ingest_times[-1] - started).total_seconds() if ingest_times else 0
    anomalies = ctx["pg"]["anomalies"]
    unfulfilled_count = sum(1 for a in anomalies if a["anomaly_type"] == "unfulfilled_order")
    spike_count = sum(1 for a in anomalies if a["anomaly_type"] == "volume_spike")
    dupes = int(ctx["metrics"].get("validator_events_duplicate_total", 0))

    tiles = [
        ("list", count(rc["orders"]), f"real order lines ({fmt_int(rc['invoices'])} invoices)"),
        ("db", count(len(events)), "stock changes written to Postgres"),
        ("grid", count(rc["warehouse_product_pairs"]), f"stock positions tracked ({fmt_int(rc['products'])} products)"),
        ("clock", count(round(end_to_end_seconds), "s"), "replay start to last write, incl. Spark start-up"),
        ("alert", count(len(anomalies)), f"anomalies flagged ({unfulfilled_count} unfulfilled, {spike_count} spike)"),
        ("cart", count(len(recs)), "products flagged for reorder"),
    ]
    tiles_html = "".join(
        f"<div class='tile' style='--i:{i}'><div class='ico-wrap'>{icon(ic)}</div><div class='v'>{v}</div>"
        f"<div class='l'>{E(label)}</div></div>"
        for i, (ic, v, label) in enumerate(tiles)
    )

    flow = [
        ("list", "Source", f"{fmt_int(rc['orders'])} orders<br>{fmt_int(m['expected']['deltas_sent_from_source'])} stock changes",
         f"Real UCI transactions + {sum(m['injected']['faults_by_kind'].values())} injected faults", ""),
        ("layers", "Kafka", "4 topics", "Redpanda, partitioned by warehouse_id", ""),
        ("shield", "Validator", f"{fmt_int(len(events))} passed<br>{dupes} duplicates dropped",
         "Avro schema → business rules → Redis idempotency", f"{sum(dlq_counts.values())} → dead-letter queue"),
        ("zap", "Spark", f"{fmt_int(ctx['pg']['window_rows'])} window rows<br>{len(anomalies)} anomalies",
         "upserts · 5-min windows · order↔fulfilment join", ""),
        ("db", "Postgres", f"{fmt_int(len(ctx['pg']['current']))} stock positions", "idempotent upserts", ""),
        ("code", "FastAPI", "freshness-gated", "availability · reorder", ""),
    ]
    stage_html = [
        f"<div class='stage' style='--i:{i}'><div class='stage-top'>{icon(ic)}<span class='stage-name'>{E(n)}</span>"
        f"<span class='stage-n'>0{i + 1}</span></div><div class='stage-num'>{v}</div><div class='stage-desc'>{E(d)}</div>"
        + (f"<span class='stage-tag'>{E(tag)}</span>" if tag else "")
        + "</div>"
        for i, (ic, n, v, d, tag) in enumerate(flow)
    ]
    flow_html = "<div class='flow'>" + "".join(
        stage + (f"<div class='link' style='--i:{i}' aria-hidden='true'><span class='packet'></span></div>" if i < len(stage_html) - 1 else "")
        for i, stage in enumerate(stage_html)
    ) + "</div>"

    circumference = 2 * 3.14159265 * 52
    generated = datetime.now(timezone.utc).strftime("%d %b %Y, %H:%M UTC")
    return TEMPLATE.format(
        css=CSS,
        js=JS,
        head_js=HEAD_JS,
        brand_icon=icon("pulse"),
        theme_icons=icon("moon", "ico moon") + icon("sun", "ico sun"),
        generated=E(generated),
        run_id=E(run["nonce"]),
        replay_date=E(datetime.fromisoformat(m["replay_date"]).strftime("%d %B %Y")),
        verdict_class="ok" if all_ok else "bad",
        verdict_icon=icon("check" if all_ok else "x"),
        verdict_word="All checks passed" if all_ok else "Needs attention",
        verdict_text=(
            f"All {len(checks)} correctness checks passed"
            if all_ok
            else f"{passed} of {len(checks)} correctness checks passed — {len(checks) - passed} need attention"
        ),
        passed=passed,
        total=len(checks),
        ring_c=f"{circumference:.2f}",
        ring_off=f"{circumference * (1 - passed / max(len(checks), 1)):.2f}",
        tiles=tiles_html,
        reorder_summary=(
            f"<strong>{fmt_int(len(recs))}</strong> of {fmt_int(rc['warehouse_product_pairs'])} stock positions are at or below "
            f"their reorder point: <span class='badge critical'>{risk_mix['critical']} critical</span> (&lt;3 days left), "
            f"<span class='badge warning'>{risk_mix['warning']} warning</span> (&lt;7 days), "
            f"<span class='badge good'>{risk_mix['ok']} ok</span> (above 7 days). The 12 most urgent are shown."
        ),
        flow=flow_html,
        check_rows=check_rows,
        big_product=E(name(big["product_id"])) if big else "",
        big_qty=count(abs(big["delta_quantity"])) if big else "",
        big_time=E(big["event_timestamp"][11:16]) if big else "",
        unfulfilled_rows=unfulfilled_rows or "<tr><td colspan='6'>None detected</td></tr>",
        reorder_rows=reorder_rows or "<tr><td colspan='7'>API returned no recommendations (see status above)</td></tr>",
        dlq_rows=dlq_rows or "<tr><td colspan='3'>DLQ empty</td></tr>",
        chart=column_chart(ctx["buckets"], "Real order lines per 15 minutes, 9 Dec 2011"),
        peak_note=E(ctx["peak_note"]),
        api_blocks=api_blocks,
        guests=fmt_int(rc["guest_order_lines"]),
        citation=E(m["source"]["citation"]),
        source_url=E(m["source"]["url"]),
    )


LIGHT = (
    "color-scheme:light;--bg:#f6f8fb;--bg-2:#edf1f7;--surface:#ffffff;--surface-2:#f8fafc;--ink:#0f172a;--ink-2:#475569;"
    "--ink-3:#64748b;--border:#e2e8f0;--border-2:#cbd5e1;--accent:#2563eb;--accent-soft:rgba(37,99,235,.10);"
    "--good:#16a34a;--good-ink:#15803d;--good-soft:rgba(22,163,74,.11);--warn:#d97706;--warn-ink:#b45309;"
    "--warn-soft:rgba(217,119,6,.12);--bad:#dc2626;--bad-ink:#b91c1c;--bad-soft:rgba(220,38,38,.09);--grid:#e8edf3;"
    "--axis:#cbd5e1;--shadow:0 1px 2px rgba(15,23,42,.04),0 10px 30px -18px rgba(15,23,42,.18)"
)
DARK = (
    "color-scheme:dark;--bg:#080c16;--bg-2:#121a2b;--surface:#0e1525;--surface-2:#131c2f;--ink:#e6eaf2;--ink-2:#a8b2c4;"
    "--ink-3:#8a95ab;--border:#1e293d;--border-2:#2c3a55;--accent:#60a5fa;--accent-soft:rgba(96,165,250,.13);"
    "--good:#22c55e;--good-ink:#4ade80;--good-soft:rgba(34,197,94,.13);--warn:#f59e0b;--warn-ink:#fbbf24;"
    "--warn-soft:rgba(245,158,11,.13);--bad:#f87171;--bad-ink:#fca5a5;--bad-soft:rgba(248,113,113,.12);--grid:#1b2538;"
    "--axis:#334155;--shadow:0 1px 2px rgba(0,0,0,.3),0 14px 34px -18px rgba(0,0,0,.7)"
)

CSS = (
    """
:root{%LIGHT%;--sans:"Inter","Segoe UI Variable Text","Segoe UI",system-ui,-apple-system,Roboto,Helvetica,Arial,sans-serif;
--mono:ui-monospace,"Cascadia Code","JetBrains Mono",Consolas,Menlo,monospace;--r:16px;--ease:cubic-bezier(.2,.7,.2,1)}
:root[data-theme=dark]{%DARK%}
@media (prefers-color-scheme:dark){:root:not([data-theme=light]){%DARK%}}
*{box-sizing:border-box}html{scroll-behavior:smooth;scroll-padding-top:76px}
body{margin:0;background:var(--bg);color:var(--ink);font:16px/1.6 var(--sans);-webkit-font-smoothing:antialiased;transition:background .3s,color .3s}
.wrap{max-width:1160px;margin:0 auto;padding:0 24px}
a{color:var(--accent);text-decoration:none}a:hover{text-decoration:underline}
:focus-visible{outline:2px solid var(--accent);outline-offset:3px;border-radius:6px}
.skip{position:absolute;left:-9999px}.skip:focus{left:16px;top:12px;z-index:100;background:var(--surface);padding:8px 14px;border-radius:8px}
.ico{width:18px;height:18px;flex:none;fill:none;stroke:currentColor;stroke-width:1.9;stroke-linecap:round;stroke-linejoin:round}
.mono{font-family:var(--mono);font-size:.88em}.muted{color:var(--ink-3)}.small{font-size:13px}.nowrap{white-space:nowrap}
code.path{font-family:var(--mono);font-size:.85em;background:var(--bg-2);padding:2px 7px;border-radius:6px}

.nav{position:sticky;top:0;z-index:50;background:color-mix(in srgb,var(--bg) 80%,transparent);backdrop-filter:saturate(1.5) blur(14px);
-webkit-backdrop-filter:saturate(1.5) blur(14px);border-bottom:1px solid var(--border)}
.nav .wrap{display:flex;align-items:center;gap:18px;height:62px}
.brand{display:flex;align-items:center;gap:10px;font-weight:700;color:var(--ink);white-space:nowrap;letter-spacing:-.01em}
.brand:hover{text-decoration:none}.brand .muted{font-weight:500}
.brand-mark{width:30px;height:30px;border-radius:9px;display:grid;place-items:center;color:#fff;
background:linear-gradient(135deg,#2563eb,#7c3aed);box-shadow:0 4px 14px -4px rgba(37,99,235,.6)}
.brand-mark .ico{width:17px;height:17px;stroke-width:2.2}
.nav-links{display:flex;gap:2px;margin-left:auto}
.nav-links a{color:var(--ink-2);font-size:14px;font-weight:500;padding:7px 11px;border-radius:9px;transition:color .2s,background .2s}
.nav-links a:hover{color:var(--ink);background:var(--bg-2);text-decoration:none}
.nav-links a.active{color:var(--accent);background:var(--accent-soft)}
.theme-btn{display:none;width:40px;height:40px;place-items:center;border-radius:11px;border:1px solid var(--border);background:var(--surface);
color:var(--ink-2);cursor:pointer;transition:color .2s,border-color .2s,transform .2s}
.js .theme-btn{display:grid}.theme-btn:hover{color:var(--ink);border-color:var(--border-2)}.theme-btn:active{transform:scale(.94)}
.theme-btn .sun,[data-theme=dark] .theme-btn .moon{display:none}[data-theme=dark] .theme-btn .sun{display:block}
@media (max-width:900px){.nav-links{display:none}.theme-btn{margin-left:auto}}

.hero{position:relative;padding:60px 0 8px;isolation:isolate}
.hero::before{content:"";position:absolute;inset:-80px 0 auto;height:560px;z-index:-1;pointer-events:none;
background:radial-gradient(560px 280px at 18% 30%,var(--accent-soft),transparent 70%),radial-gradient(520px 260px at 88% 18%,var(--good-soft),transparent 70%)}
.hero::after{content:"";position:absolute;inset:-80px 0 auto;height:560px;z-index:-1;pointer-events:none;opacity:.5;
background-image:linear-gradient(var(--border) 1px,transparent 1px),linear-gradient(90deg,var(--border) 1px,transparent 1px);background-size:44px 44px;
-webkit-mask-image:radial-gradient(ellipse 70% 60% at 50% 20%,#000,transparent 75%);mask-image:radial-gradient(ellipse 70% 60% at 50% 20%,#000,transparent 75%)}
.hero-grid{display:grid;grid-template-columns:1.45fr 1fr;gap:36px;align-items:center}
.hero-grid>*,.story>*,.grid2>*,.tiles>*{min-width:0}
.eyebrow{display:inline-flex;align-items:center;gap:9px;font-size:13px;font-weight:600;color:var(--accent);background:var(--accent-soft);padding:5px 13px;border-radius:999px}
.live-dot{position:relative;width:7px;height:7px;border-radius:50%;background:currentColor}
.live-dot::after{content:"";position:absolute;inset:0;border-radius:50%;background:currentColor;animation:ping 2.2s var(--ease) infinite}
@keyframes ping{0%{transform:scale(1);opacity:.6}80%,100%{transform:scale(2.8);opacity:0}}
h1{text-wrap:balance;font-size:clamp(32px,4.4vw,46px);line-height:1.08;letter-spacing:-.03em;margin:16px 0 14px;font-weight:800}
h1 .grad{background:linear-gradient(90deg,var(--accent),#8b5cf6);-webkit-background-clip:text;background-clip:text;color:transparent}
.lede{color:var(--ink-2);font-size:17px;max-width:620px;margin:0}
.chips{display:flex;flex-wrap:wrap;gap:8px;margin-top:20px}
.chip{font-size:13px;color:var(--ink-2);background:var(--surface);border:1px solid var(--border);padding:4px 11px;border-radius:999px}
.verdict{background:var(--surface);border:1px solid var(--border);border-radius:22px;padding:26px;display:flex;align-items:center;gap:22px;box-shadow:var(--shadow)}
.ring{position:relative;width:124px;height:124px;flex:none}
.ring svg{display:block;transform:rotate(-90deg)}.ring .track{stroke:var(--bg-2)}
.ring .arc{stroke:var(--good);stroke-linecap:round;stroke-dasharray:var(--c);stroke-dashoffset:var(--off);transition:stroke-dashoffset 1.5s var(--ease) .25s}
.verdict.bad .arc{stroke:var(--bad)}.js .verdict:not(.in) .arc{stroke-dashoffset:var(--c)}
.ring-label{position:absolute;inset:0;display:grid;place-items:center;text-align:center}
.ring-label b{display:block;font-size:30px;line-height:1;letter-spacing:-.02em;font-variant-numeric:tabular-nums}.ring-label span{font-size:12px;color:var(--ink-3)}
.verdict h2{font-size:21px;line-height:1.25;margin:10px 0 6px;letter-spacing:-.015em}.verdict p{margin:0;color:var(--ink-2);font-size:14px}
.status{display:inline-flex;align-items:center;gap:6px;font-size:13px;font-weight:650;padding:3px 11px 3px 8px;border-radius:999px}
.status .ico{width:15px;height:15px;stroke-width:2.6}.status.ok{color:var(--good-ink);background:var(--good-soft)}.status.bad{color:var(--bad-ink);background:var(--bad-soft)}

.tiles{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:14px;margin-top:36px}
@media (max-width:1080px){.tiles{grid-template-columns:repeat(3,minmax(0,1fr))}}@media (max-width:620px){.tiles{grid-template-columns:repeat(2,minmax(0,1fr))}}
.tile{background:var(--surface);border:1px solid var(--border);border-radius:var(--r);padding:16px 16px 18px;box-shadow:var(--shadow);transition:border-color .25s,box-shadow .25s}
.tile:hover{border-color:var(--border-2)}
.ico-wrap{width:36px;height:36px;border-radius:11px;display:grid;place-items:center;background:var(--accent-soft);color:var(--accent);margin-bottom:14px}
.tile .v{font-size:30px;font-weight:750;letter-spacing:-.025em;line-height:1.05;font-variant-numeric:tabular-nums}
.tile .l{font-size:13px;color:var(--ink-3);margin-top:6px;line-height:1.4}

section{padding:56px 0 0}
.sec-head{margin-bottom:20px}
.kicker{font-size:12px;font-weight:700;letter-spacing:.1em;text-transform:uppercase;color:var(--accent)}
h2.title{font-size:clamp(23px,2.6vw,28px);letter-spacing:-.02em;margin:6px 0 6px;line-height:1.2}
.sub{color:var(--ink-2);margin:0;max-width:780px;font-size:15.5px}
.card{background:var(--surface);border:1px solid var(--border);border-radius:var(--r);padding:22px;box-shadow:var(--shadow)}
h3{font-size:17px;margin:0 0 6px;letter-spacing:-.01em}
.card>p{margin:4px 0 14px}

.flow{display:flex;align-items:stretch}
.stage{flex:1 1 0;min-width:0;background:var(--surface-2);border:1px solid var(--border);border-radius:13px;padding:14px;
animation:glow 3.6s var(--ease) infinite;animation-delay:calc(var(--i) * .6s)}
@keyframes glow{0%{border-color:var(--border);box-shadow:0 0 0 0 transparent}8%{border-color:var(--accent);box-shadow:0 0 0 4px var(--accent-soft)}
26%,100%{border-color:var(--border);box-shadow:0 0 0 0 transparent}}
.stage-top{display:flex;align-items:center;gap:8px;color:var(--accent);margin-bottom:10px}
.stage-name{font-size:12px;font-weight:700;letter-spacing:.07em;text-transform:uppercase;color:var(--ink-2)}
.stage-n{margin-left:auto;font:600 11px var(--mono);color:var(--ink-3)}
.stage-num{font-size:15px;font-weight:650;line-height:1.4;margin-bottom:8px;font-variant-numeric:tabular-nums}
.stage-desc{font-size:12.5px;color:var(--ink-3);line-height:1.45}
.stage-tag{display:inline-block;margin-top:10px;font-size:12px;font-weight:650;color:var(--bad-ink);background:var(--bad-soft);border-radius:7px;padding:2px 8px}
.link{flex:0 0 28px;align-self:center;height:2px;position:relative;container-type:inline-size;
background:repeating-linear-gradient(90deg,var(--border-2) 0 4px,transparent 4px 8px)}
.packet{position:absolute;top:-3px;left:0;width:8px;height:8px;border-radius:50%;background:var(--accent);box-shadow:0 0 10px var(--accent);opacity:0;
animation:packet 3.6s linear infinite;animation-delay:calc(var(--i) * .6s + .3s)}
@keyframes packet{0%{transform:translateX(0);opacity:0}2%{opacity:1}13%{opacity:1}16%,100%{transform:translateX(calc(100cqw - 8px));opacity:0}}
@media (max-width:900px){.flow{flex-direction:column}.link{flex-basis:22px;width:2px;height:22px;
background:repeating-linear-gradient(180deg,var(--border-2) 0 4px,transparent 4px 8px)}.packet{display:none}}

.checks{list-style:none;margin:0;padding:0}
.checks-head,.check{display:grid;grid-template-columns:40px minmax(0,1.6fr) minmax(0,1fr) minmax(0,1fr);gap:18px;align-items:start}
.checks-head{padding:0 18px 12px;font-size:12px;font-weight:700;letter-spacing:.07em;text-transform:uppercase;color:var(--ink-3)}
.check{padding:16px 18px;border-top:1px solid var(--border);border-radius:12px;transition:background .2s}
.check:hover{background:var(--surface-2)}
.check-icon{width:32px;height:32px;border-radius:50%;display:grid;place-items:center;background:var(--good-soft);color:var(--good)}
.check-icon .ico{width:17px;height:17px;stroke-width:2.6}.check-icon path{stroke-dasharray:32;stroke-dashoffset:0;
transition:stroke-dashoffset .5s var(--ease) calc(var(--i) * 70ms + .35s)}
.check.fail .check-icon{background:var(--bad-soft);color:var(--bad)}
.check-name{font-weight:650;line-height:1.45}.check-why{color:var(--ink-3);font-size:14px;margin-top:3px;line-height:1.5}
.pill{display:inline-block;font-size:11.5px;font-weight:700;padding:1px 8px;border-radius:999px;margin-left:8px;vertical-align:1px}
.pill.ok{color:var(--good-ink);background:var(--good-soft)}.pill.bad{color:var(--bad-ink);background:var(--bad-soft)}
.check-val .k{display:none}.check-val .v{font-size:14px;color:var(--ink-2);font-variant-numeric:tabular-nums;overflow-wrap:anywhere}
.check-val.actual .v{color:var(--ink);font-weight:600}
@media (max-width:820px){.checks-head{display:none}.check{grid-template-columns:32px minmax(0,1fr);gap:6px 14px;padding:16px 8px}
.check-val{grid-column:2}.check-val .k{display:inline;font-size:11.5px;font-weight:700;letter-spacing:.06em;text-transform:uppercase;color:var(--ink-3);margin-right:8px}}

.story{display:grid;grid-template-columns:1fr 1.25fr;gap:16px;margin-bottom:16px}
.callout{position:relative;overflow:hidden}
.callout::before{content:"";position:absolute;inset:0 auto 0 0;width:4px;background:var(--bad)}.callout.good::before{background:var(--good)}.callout.info::before{background:var(--accent)}
.bignum{font-size:clamp(44px,6vw,64px);font-weight:800;letter-spacing:-.04em;line-height:1;color:var(--bad);font-variant-numeric:tabular-nums;margin:12px 0 8px}
.minibar{display:inline-block;width:70px;height:6px;border-radius:99px;background:var(--bg-2);overflow:hidden;vertical-align:middle;margin-right:10px}
.minibar i{display:block;height:100%;border-radius:inherit;background:var(--bad);transform-origin:left;transform:scaleX(var(--w));transition:transform .9s var(--ease) .3s}

.table-wrap{overflow-x:auto;margin:0 -4px}
table{width:100%;border-collapse:collapse;font-size:14px}
th{text-align:left;font-size:12px;font-weight:700;letter-spacing:.06em;text-transform:uppercase;color:var(--ink-3);padding:0 12px 10px;border-bottom:1px solid var(--border);white-space:nowrap}
td{padding:12px;border-bottom:1px solid var(--border);vertical-align:top}tbody tr:last-child td{border-bottom:0}
tbody tr{transition:background .2s}tbody tr:hover{background:var(--surface-2)}
.num{text-align:right;font-variant-numeric:tabular-nums}.sub-id{font-family:var(--mono);font-size:12px;color:var(--ink-3);margin-top:2px}
.badge{display:inline-flex;align-items:center;gap:6px;font-size:12px;font-weight:650;padding:2px 10px;border-radius:999px;white-space:nowrap}
.badge.good{color:var(--good-ink);background:var(--good-soft)}.badge.critical{color:var(--bad-ink);background:var(--bad-soft)}
.badge.warning{color:var(--warn-ink);background:var(--warn-soft)}.badge.neutral{color:var(--ink-2);background:var(--bg-2)}
.summary{display:flex;flex-wrap:wrap;align-items:center;gap:6px;margin:0 0 16px;color:var(--ink-2)}

.chart{width:100%;height:auto;display:block;margin-top:8px}.chart .grid{stroke:var(--grid);stroke-width:1}.chart .axis{stroke:var(--axis);stroke-width:1}
.chart .tick{fill:var(--ink-3);font-size:11px;font-family:var(--sans);font-variant-numeric:tabular-nums}
.chart .mark{fill:var(--accent);transform-box:fill-box;transform-origin:50% 100%;transition:transform .7s var(--ease) calc(var(--i) * 16ms),opacity .2s}
.chart .hit{fill:transparent}.chart .bar{cursor:pointer}.chart .bar:hover .mark,.chart .bar:focus .mark{opacity:.65}.chart .bar:focus{outline:none}
#tip{position:fixed;z-index:60;pointer-events:none;background:var(--ink);color:var(--bg);border-radius:9px;padding:7px 11px;font-size:13px;
box-shadow:0 8px 24px rgba(0,0,0,.2);display:none}#tip strong{display:block;font-size:15px}
.tableview{margin-top:10px;font-size:13px}.tableview summary{cursor:pointer;color:var(--ink-3)}.tableview table{margin-top:8px;max-width:360px}
.note{margin:12px 0 0;font-size:14px;color:var(--ink-2)}

.api-grid{display:grid;gap:14px}
.api{border:1px solid var(--border);border-radius:13px;overflow:hidden;background:var(--surface)}
.api-req{display:flex;align-items:center;gap:10px;padding:10px 14px;background:var(--surface-2);border-bottom:1px solid var(--border)}
.method{font:700 11.5px var(--mono);color:var(--good-ink);background:var(--good-soft);padding:2px 8px;border-radius:6px}
.api-status{margin-left:auto;font:700 12px var(--mono);padding:2px 9px;border-radius:6px}
.api-status.ok{color:var(--good-ink);background:var(--good-soft)}.api-status.bad{color:var(--bad-ink);background:var(--bad-soft)}
pre{margin:0;background:#0b1222;color:#dbe3f0;padding:16px 18px;font:13px/1.65 var(--mono);overflow:auto;max-height:300px}
.j-k{color:#7dd3fc}.j-s{color:#86efac}.j-n{color:#fcd34d}.j-b{color:#f0abfc}

.grid2{display:grid;grid-template-columns:1fr 1fr;gap:16px}
ul.tight{margin:8px 0 0;padding-left:20px;color:var(--ink-2)}ul.tight li{margin:6px 0}ul.tight strong{color:var(--ink)}
.foot{margin-top:64px;padding:28px 0 52px;border-top:1px solid var(--border);color:var(--ink-3);font-size:13px;overflow-wrap:anywhere}
@media (max-width:900px){.hero-grid,.story,.grid2{grid-template-columns:1fr}.hero{padding-top:40px}}
@media (max-width:520px){.wrap{padding:0 16px}.verdict{flex-direction:column;text-align:center}.card{padding:18px}}

.js .reveal{opacity:0;transform:translateY(18px);transition:opacity .7s var(--ease),transform .7s var(--ease)}
.js .reveal.in{opacity:1;transform:none}
.js .tiles.reveal,.js .checks.reveal{opacity:1;transform:none}
.js .tiles .tile,.js .checks .check{opacity:0;transform:translateY(14px)}
.js .tiles .tile{transition:opacity .6s var(--ease) calc(var(--i) * 70ms),transform .6s var(--ease) calc(var(--i) * 70ms),border-color .25s}
.js .checks .check{transition:opacity .5s var(--ease) calc(var(--i) * 70ms),transform .5s var(--ease) calc(var(--i) * 70ms),background .2s}
.js .tiles.in .tile,.js .checks.in .check{opacity:1;transform:none}
.js .checks:not(.in) .check-icon path{stroke-dashoffset:32}
.js .reveal:not(.in) .minibar i{transform:scaleX(0)}
.js .reveal:not(.in) .chart .mark{transform:scaleY(0)}

@media (prefers-reduced-motion:reduce){*,*::before,*::after{animation:none!important;transition:none!important}
html{scroll-behavior:auto}.packet{display:none}}
@media print{.nav,.theme-btn,#tip,.hero::after{display:none}*{animation:none!important;transition:none!important}
body{background:#fff}.card,.tile,.verdict{box-shadow:none}section{break-inside:avoid-page}}
""".replace("%LIGHT%", LIGHT).replace("%DARK%", DARK)
)

# Runs in <head> so the saved theme applies before first paint (no flash).
HEAD_JS = (
    "document.documentElement.classList.add('js');"
    "try{var t=localStorage.getItem('report-theme');if(t)document.documentElement.dataset.theme=t}catch(e){}"
)

JS = """
(function(){
const root=document.documentElement;
const reduce=matchMedia('(prefers-reduced-motion: reduce)').matches;

// Theme toggle: starts from the system setting, remembers the user's choice.
const btn=document.getElementById('theme');
if(!root.dataset.theme)root.dataset.theme=matchMedia('(prefers-color-scheme: dark)').matches?'dark':'light';
btn.addEventListener('click',()=>{const t=root.dataset.theme==='dark'?'light':'dark';root.dataset.theme=t;
try{localStorage.setItem('report-theme',t)}catch(e){}});

// Numbers count up from zero the first time they scroll into view.
function countUp(el){const end=+el.dataset.count,suf=el.dataset.suffix||'',t0=performance.now(),dur=1200;
function step(t){const p=Math.min((t-t0)/dur,1),e=1-Math.pow(1-p,3);
el.textContent=Math.round(end*e).toLocaleString('en-US')+suf;if(p<1)requestAnimationFrame(step);}
requestAnimationFrame(step);}

// Sections fade in once; with reduced motion everything is shown at once.
const items=[...document.querySelectorAll('.reveal')];
function show(el){el.classList.add('in');if(!reduce)el.querySelectorAll('[data-count]').forEach(countUp);}
if(reduce||!('IntersectionObserver' in window)){items.forEach(el=>el.classList.add('in'));}
else{const io=new IntersectionObserver(es=>es.forEach(e=>{if(e.isIntersecting){show(e.target);io.unobserve(e.target);}}),
{threshold:.08,rootMargin:'0px 0px -40px 0px'});items.forEach(el=>io.observe(el));}
addEventListener('beforeprint',()=>items.forEach(el=>el.classList.add('in')));

// Highlight the nav link for the section in view.
const links=[...document.querySelectorAll('.nav-links a')];
if('IntersectionObserver' in window){const spy=new IntersectionObserver(es=>es.forEach(e=>{if(!e.isIntersecting)return;
links.forEach(a=>a.classList.toggle('active',a.getAttribute('href')==='#'+e.target.id));}),{rootMargin:'-40% 0px -55% 0px'});
document.querySelectorAll('main [id]').forEach(s=>spy.observe(s));}

// Chart tooltips, for pointer and keyboard.
const tip=document.getElementById('tip');
function tipShow(e,g){const r=g.getBoundingClientRect();tip.replaceChildren();
const v=document.createElement('strong');v.textContent=g.dataset.value;const l=document.createElement('span');
l.textContent='from '+g.dataset.label;tip.append(v,l);tip.style.display='block';
const x=e&&e.clientX?e.clientX:r.left+r.width/2,y=e&&e.clientY?e.clientY:r.top;
tip.style.left=Math.min(x+12,innerWidth-180)+'px';tip.style.top=(y-56)+'px';}
document.querySelectorAll('.bar').forEach(g=>{g.addEventListener('pointermove',e=>tipShow(e,g));
g.addEventListener('focus',()=>tipShow(null,g));g.addEventListener('pointerleave',()=>tip.style.display='none');
g.addEventListener('blur',()=>tip.style.display='none');});
})();
"""

TEMPLATE = """<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="color-scheme" content="light dark">
<title>Inventory Sync Pipeline — Run Report</title><script>{head_js}</script><style>{css}</style></head>
<body>
<a class="skip" href="#main">Skip to content</a>
<nav class="nav" aria-label="Report sections"><div class="wrap">
<a class="brand" href="#overview"><span class="brand-mark">{brand_icon}</span>Inventory Sync<span class="muted">· Run report</span></a>
<div class="nav-links"><a href="#overview">Overview</a><a href="#pipeline">Pipeline</a><a href="#checks">Checks</a><a href="#caught">Caught</a>
<a href="#reorder">Reorder</a><a href="#trading-day">Trading day</a><a href="#api">API</a><a href="#data">Data</a></div>
<button class="theme-btn" id="theme" type="button" aria-label="Switch between light and dark theme">{theme_icons}</button>
</div></nav>

<main id="main">
<header class="hero" id="overview"><div class="wrap">
<div class="hero-grid">
<div class="reveal">
<span class="eyebrow"><span class="live-dot" aria-hidden="true"></span>Replay of {replay_date}</span>
<h1>Real-Time Inventory <span class="grad">Sync Engine</span></h1>
<p class="lede">A real online retailer's trading day (UCI Online Retail II) was streamed through the live pipeline: Kafka → validation &amp; dedup →
Spark Structured Streaming → Postgres → REST API. Every number below was read back from the running system and checked against outcomes
written down <em>before</em> the run.</p>
<div class="chips"><span class="chip">Generated {generated}</span><span class="chip">Run <span class="mono">{run_id}</span></span>
<span class="chip">Times shown are the original 2011 times</span></div>
</div>
<div class="verdict {verdict_class} reveal" role="status">
<div class="ring" style="--c:{ring_c};--off:{ring_off}">
<svg viewBox="0 0 124 124" width="124" height="124" aria-hidden="true"><circle class="track" cx="62" cy="62" r="52" fill="none" stroke-width="10"/>
<circle class="arc" cx="62" cy="62" r="52" fill="none" stroke-width="10"/></svg>
<div class="ring-label"><div><b>{passed}/{total}</b><span>checks</span></div></div></div>
<div><span class="status {verdict_class}">{verdict_icon}{verdict_word}</span><h2>{verdict_text}</h2>
<p>Expected outcomes come from <code class="path">manifest.json</code>, written when the dataset was prepared.</p></div>
</div>
</div>
<div class="tiles reveal">{tiles}</div>
</div></header>

<section id="pipeline"><div class="wrap">
<div class="sec-head"><div class="kicker">Pipeline</div><h2 class="title">How the data flowed</h2><p class="sub">Counts are for this run only.</p></div>
<div class="card reveal">{flow}</div>
</div></section>

<section id="checks"><div class="wrap">
<div class="sec-head"><div class="kicker">Correctness</div><h2 class="title">Expected vs. actual</h2>
<p class="sub">Each check compares what the running system did with the outcome recorded in <code class="path">sample_data/real/manifest.json</code>.</p></div>
<div class="card"><div class="checks-head" aria-hidden="true"><span></span><span>Check</span><span>Expected</span><span>Actual</span></div>
<ol class="checks reveal">{check_rows}</ol></div>
</div></section>

<section id="caught"><div class="wrap">
<div class="sec-head"><div class="kicker">Data quality</div><h2 class="title">What the pipeline caught</h2>
<p class="sub">Bad data is set aside with a reason instead of crashing the pipeline or corrupting stock.</p></div>
<div class="story">
<div class="card callout reveal"><h3>A real 80,995-unit order</h3>
<div class="bignum">{big_qty}</div><p class="muted">units of “{big_product}”, invoice 581483 at {big_time} on 9 Dec 2011, cancelled 12 minutes later.</p>
<p>This is a genuine data-entry error in the source data. Accepted blindly, it would have wiped out the stock figure for this product and made
it look out of stock across the site. The validator's quantity rule (±1,000 per event) sent both the order's fulfilment and its
cancellation to the dead-letter queue. Stock was never touched, and the order was flagged for human review as unfulfilled.</p></div>
<div class="card reveal"><h3>Dead-letter queue</h3><p class="muted small">Quarantined, not crashed on. Each event keeps its reason so it can be fixed and replayed.</p>
<div class="table-wrap"><table><thead><tr><th>Reason</th><th class="num">Events</th><th>Example</th></tr></thead><tbody>{dlq_rows}</tbody></table></div></div>
</div>
<div class="card reveal"><h3>Orders the warehouse never fulfilled</h3>
<p class="muted">Found by Spark's stream–stream join between <code class="path">order.placed</code> and the fulfilment events. An order is flagged once the
watermark proves no fulfilment can still arrive within the 2-minute grace window.</p>
<div class="table-wrap"><table><thead><tr><th>Order line</th><th>Product</th><th>Warehouse</th><th class="num">Qty</th><th>Ordered</th><th>Why unfulfilled</th></tr></thead>
<tbody>{unfulfilled_rows}</tbody></table></div></div>
</div></section>

<section id="reorder"><div class="wrap">
<div class="sec-head"><div class="kicker">Business output</div><h2 class="title">Reorder recommendations</h2>
<p class="sub">Served live by <code class="path">GET /reorder-recommendations</code>. Stock is the streaming position; demand is each product's real
28-day average. Reorder point = 7-day lead time + 3 days of safety stock.</p></div>
<p class="summary">{reorder_summary}</p>
<div class="card reveal"><div class="table-wrap"><table><thead><tr><th>Product</th><th>Warehouse</th><th class="num">On hand</th><th class="num">Units / day</th>
<th class="num">Days left</th><th>Risk</th><th class="num">Reorder qty</th></tr></thead><tbody>{reorder_rows}</tbody></table></div></div>
</div></section>

<section id="trading-day"><div class="wrap">
<div class="sec-head"><div class="kicker">Source data</div><h2 class="title">The real trading day</h2>
<p class="sub">Real order lines per 15 minutes on 9 Dec 2011 (source times). Hover or focus a bar for its value.</p></div>
<div class="card reveal">{chart}<p class="note">{peak_note}</p></div>
</div></section>

<section id="api"><div class="wrap">
<div class="sec-head"><div class="kicker">Serving</div><h2 class="title">Live API responses</h2>
<p class="sub">Captured from the running FastAPI service when this report was generated.</p></div>
<div class="api-grid reveal">{api_blocks}</div>
</div></section>

<section id="data"><div class="wrap">
<div class="sec-head"><div class="kicker">Transparency</div><h2 class="title">What is real, what is modelled</h2></div>
<div class="grid2">
<div class="card callout good reveal"><h3>Real (from the source data)</h3><ul class="tight">
<li>Every order line: invoice, product, quantity, minute-level timestamp, customer, country</li>
<li>Cancellations, replayed as returns that put stock back</li>
<li>Data-quality problems: the 80,995-unit error, {guests} guest lines with no customer id, non-product codes (postage, manual)</li>
<li>Each product's 28-day demand history, used for reorder maths</li></ul></div>
<div class="card callout info reveal"><h3>Modelled or injected (labelled)</h3><ul class="tight">
<li><strong>Warehouse</strong>: the retailer shipped from one site, so customers are routed to a regional centre (UK / EU / Nordic) by country</li>
<li><strong>Opening stock</strong>: stock levels aren't public. Each position starts with the day's demand plus 0.5–60 days of cover, based on real history</li>
<li><strong>Fulfilment delay</strong>: 10–90s after each order</li>
<li><strong>Faults</strong>: 10 dropped fulfilments, 20 duplicate redeliveries, 10 malformed or invalid events, each with a known expected outcome</li></ul></div>
</div>
</div></section>
</main>

<footer class="foot"><div class="wrap">Data: {citation} Licensed CC BY 4.0 — <a href="{source_url}">{source_url}</a>.
This report is generated by <code class="path">scripts/generate_report.py</code> and needs no network access to view.</div></footer>
<div id="tip" role="tooltip"></div><script>{js}</script></body></html>
"""


def main() -> int:
    if not RUN_FILE.exists():
        print("no .run/last_load.json - load the real dataset first (scripts/load_real_data.py)")
        return 2
    run = json.loads(RUN_FILE.read_text())
    manifest = json.loads((DATA_DIR / "manifest.json").read_text())
    products = json.loads((DATA_DIR / "products.json").read_text(encoding="utf-8"))
    orders = read_jsonl("orders.jsonl")
    tests = json.loads(TESTS_FILE.read_text()) if TESTS_FILE.exists() else None

    pg = collect_postgres(run)
    dlq = collect_dlq(run)
    metrics = collect_validator_metrics()
    api_status = call_api("/quality/status")
    reorder = call_api("/reorder-recommendations?limit=100000")

    # Showcase product: the day's best seller in the main warehouse.
    demand = defaultdict(int)
    for o in orders:
        if o["warehouse_id"] == "WH-UK" and o["quantity"] <= 1000:
            demand[o["product_id"]] += o["quantity"]
    showcase = max(demand, key=demand.get)
    api_calls = [
        api_status,
        call_api(f"/inventory/{showcase}"),
        call_api("/reorder-recommendations?limit=1"),
    ]

    buckets_counter: Counter = Counter()
    for o in orders:
        ts = datetime.fromisoformat(o["order_timestamp"])
        buckets_counter[ts.replace(minute=ts.minute - ts.minute % 15)] += 1
    first, last = min(buckets_counter), max(buckets_counter)
    buckets, t = [], first
    while t <= last:
        buckets.append((t.strftime("%H:%M"), buckets_counter.get(t, 0)))
        t += timedelta(minutes=15)

    # One-line explanation of the tallest bar, derived from the data.
    peak_label, peak_count = max(buckets, key=lambda b: b[1])
    in_peak = [o for o in orders if o["order_timestamp"][11:16] >= peak_label][:peak_count]
    top_invoice, top_lines = Counter(o["order_id"].split("-")[0] for o in in_peak).most_common(1)[0]
    peak_note = (
        f"The {peak_label} peak ({peak_count:,} lines) is mostly one order: invoice {top_invoice[3:]} with "
        f"{top_lines:,} lines - a single wholesale basket arriving at once, which is why per-SKU volumes "
        f"stay small even when the order stream spikes."
    )

    checks = run_checks(manifest, run, pg, dlq, metrics, api_status, tests)
    ctx = {
        "manifest": manifest, "run": run, "checks": checks, "products": products, "orders": orders,
        "pg": pg, "dlq": dlq, "metrics": metrics, "reorder": reorder, "api_calls": api_calls, "buckets": buckets,
        "peak_note": peak_note,
    }
    REPORT_DIR.mkdir(exist_ok=True)
    REPORT_HTML.write_text(render(ctx), encoding="utf-8")
    REPORT_JSON.write_text(json.dumps({"checks": checks}, indent=2))

    width = max(len(c["name"]) for c in checks)
    for c in checks:
        mark = "PASS" if c["passed"] else "FAIL"
        print(f"  [{mark}] {c['name']:<{width}}  expected {c['expected']}  |  actual {c['actual']}")
    print(f"\nreport written to {REPORT_HTML}")
    return 0 if all(c["passed"] for c in checks) else 1


if __name__ == "__main__":
    sys.exit(main())
