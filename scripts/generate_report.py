"""Builds a self-contained HTML run report from a live pipeline run.

The report is evidence, not decoration: every number on it is read back out
of the running system (Postgres hot tier, the DLQ topic, the validator's
Prometheus metrics, the serving API) and checked against what
scripts/prepare_real_data.py said *before the run* should happen. A check
can fail, and the page says so.

One HTML file, no external CSS/JS/fonts: it opens offline, can be attached
to an email, and looks the same on an interviewer's laptop.

Usage (right after scripts/load_real_data.py, while the pipeline is fresh):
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
# Collecting evidence from the live system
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
    """Reads the dead-letter topic directly - the ground truth for what was
    quarantined and why - keeping only messages written during this run."""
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
# Checks: expected (written before the run) vs. actual (read from the system)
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


def status_badge(passed: bool) -> str:
    return (
        '<span class="badge good"><span aria-hidden="true">✓</span> Pass</span>'
        if passed
        else '<span class="badge critical"><span aria-hidden="true">✕</span> Fail</span>'
    )


def risk_badge(days) -> str:
    if days is None:
        return '<span class="badge neutral">No demand</span>'
    if days < 3:
        return '<span class="badge critical"><span aria-hidden="true">●</span> Critical</span>'
    if days < 7:
        return '<span class="badge warning"><span aria-hidden="true">▲</span> Warning</span>'
    return '<span class="badge good"><span aria-hidden="true">✓</span> OK</span>'


def column_chart(buckets: list[tuple[str, int]], title: str) -> str:
    """Single-series column chart as inline SVG with per-bar hover tooltips
    and a table view. One series, so no legend - the title names it."""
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
            f'<g class="bar" tabindex="0" data-label="{E(label)}" data-value="{value:,} order lines">'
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
        # capwords, not str.title(): title() turns "CHILDREN'S" into "Children'S".
        return string.capwords(products.get(pid, pid).lower())

    check_rows = "".join(
        f"<tr><td>{status_badge(c['passed'])}</td><td><strong>{E(c['name'])}</strong>"
        f"<div class='muted'>{E(c['why'])}</div></td><td>{E(c['expected'])}</td><td>{E(c['actual'])}</td></tr>"
        for c in checks
    )

    # Unfulfilled orders, labelled with *why* each one is unfulfilled.
    injected = {f"{o}:{run['nonce']}" for o in m["injected"]["dropped_fulfilments"]}
    orders_by_id = {f"{o['order_id']}:{run['nonce']}": o for o in ctx["orders"]}
    unfulfilled_rows = ""
    for a in sorted(
        (a for a in ctx["pg"]["anomalies"] if a["anomaly_type"] == "unfulfilled_order"),
        key=lambda a: a["details"].get("order_timestamp", ""),
    ):
        oid = a["details"].get("order_id", "")
        src = orders_by_id.get(oid, {})
        cause = (
            "Simulated warehouse outage (fulfilment never sent)"
            if oid in injected
            else "Fulfilment rejected by data-quality rules"
            if oid in orders_by_id
            else "Not in the expected list"
        )
        unfulfilled_rows += (
            f"<tr><td class='mono'>{E(oid.rsplit(':', 1)[0])}</td><td>{E(name(a['product_id']))}"
            f"<div class='muted mono'>{E(a['product_id'])}</div></td><td>{E(a['warehouse_id'])}</td>"
            f"<td class='num'>{fmt_int(a['details'].get('quantity', 0))}</td>"
            f"<td>{E(src.get('order_timestamp', '')[11:16])}</td><td>{E(cause)}</td></tr>"
        )

    recs = ctx["reorder"]["body"] if ctx["reorder"]["status"] == 200 else []
    reorder_rows = ""
    risk_mix = Counter(
        "critical" if r["days_until_stockout"] is not None and r["days_until_stockout"] < 3
        else "warning" if r["days_until_stockout"] is not None and r["days_until_stockout"] < 7
        else "ok"
        for r in recs
    )
    for r in recs[:12]:
        days = r["days_until_stockout"]
        days_text = "—" if days is None else f"{days:.1f}"
        reorder_rows += (
            f"<tr><td>{E(name(r['product_id']))}<div class='muted mono'>{E(r['product_id'])}</div></td>"
            f"<td>{E(r['warehouse_id'])}</td><td class='num'>{fmt_int(r['quantity_on_hand'])}</td>"
            f"<td class='num'>{r['avg_daily_consumption']:.1f}</td><td class='num'>{days_text}</td>"
            f"<td>{risk_badge(days)}</td>"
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
    dlq_rows = "".join(
        f"<tr><td class='mono'>{E(reason)}</td><td class='num'>{n}</td><td>{E(dlq_examples.get(reason, ''))}</td></tr>"
        for reason, n in dlq_counts.most_common()
    )

    api_blocks = "".join(
        f"<div class='api'><div class='api-req'><span class='method'>GET</span> <span class='mono'>{E(c['path'])}</span>"
        f"<span class='api-status {'ok' if c['status'] == 200 else 'bad'}'>{c['status']}</span></div>"
        f"<pre>{E(json.dumps(c['body'], indent=2, default=str)[:1400])}</pre></div>"
        for c in ctx["api_calls"]
    )

    big = m["real_data_quality_rejects"][0] if m["real_data_quality_rejects"] else None
    events = ctx["pg"]["events"]
    ingest_times = sorted(e["ingested_at"] for e in events)
    started = datetime.fromisoformat(run["started_at"])
    # Wall time from the first replayed event to the last hot-tier write. It
    # includes validation and Spark's JVM start-up, so it is not a latency
    # figure - a per-event latency can't be measured from a bulk replay
    # (ingested_at is the writing transaction's start time, shared by a batch).
    end_to_end_seconds = (ingest_times[-1] - started).total_seconds() if ingest_times else 0
    anomalies = ctx["pg"]["anomalies"]

    flow = [
        ("Source", f"{fmt_int(rc['orders'])} orders<br>{fmt_int(m['expected']['deltas_sent_from_source'])} stock changes", f"Real UCI transactions + {sum(m['injected']['faults_by_kind'].values())} injected faults"),
        ("Kafka (Redpanda)", "4 topics", "partitioned by warehouse_id"),
        ("Validator", f"{fmt_int(len(events))} passed<br>{sum(dlq_counts.values())} to DLQ · {int(ctx['metrics'].get('validator_events_duplicate_total', 0))} dupes", "Avro → Great Expectations → Redis idempotency"),
        ("Spark Streaming", f"{fmt_int(ctx['pg']['window_rows'])} window rows<br>{len(anomalies)} anomalies", "upsert · 5-min windows · order↔fulfilment join"),
        ("Postgres hot tier", f"{fmt_int(len(ctx['pg']['current']))} stock positions", "idempotent upserts"),
        ("FastAPI", "freshness-gated", "availability · stockout · reorder"),
    ]
    flow_html = '<div class="flow">' + '<div class="arrow" aria-hidden="true">→</div>'.join(
        f"<div class='stage'><div class='stage-name'>{E(n)}</div><div class='stage-num'>{v}</div><div class='muted small'>{E(d)}</div></div>"
        for n, v, d in flow
    ) + "</div>"

    generated = datetime.now(timezone.utc).strftime("%d %b %Y, %H:%M UTC")
    return TEMPLATE.format(
        css=CSS,
        js=JS,
        generated=E(generated),
        run_id=E(run["nonce"]),
        replay_date=E(datetime.fromisoformat(m["replay_date"]).strftime("%d %B %Y")),
        verdict_class="ok" if all_ok else "bad",
        verdict_icon="✓" if all_ok else "✕",
        verdict_text=(
            f"All {len(checks)} correctness checks passed"
            if all_ok
            else f"{passed} of {len(checks)} correctness checks passed — {len(checks) - passed} need attention"
        ),
        orders=fmt_int(rc["orders"]),
        invoices=fmt_int(rc["invoices"]),
        products=fmt_int(rc["products"]),
        pairs=fmt_int(rc["warehouse_product_pairs"]),
        events=fmt_int(len(events)),
        end_to_end=f"{end_to_end_seconds:.0f}s",
        anomaly_count=len(anomalies),
        unfulfilled_count=sum(1 for a in anomalies if a["anomaly_type"] == "unfulfilled_order"),
        spike_count=sum(1 for a in anomalies if a["anomaly_type"] == "volume_spike"),
        reorder_count=fmt_int(len(recs)),
        reorder_summary=(
            f"{fmt_int(len(recs))} of {fmt_int(rc['warehouse_product_pairs'])} stock positions are at or below their reorder "
            f"point: {risk_mix['critical']} critical (&lt;3 days left), {risk_mix['warning']} warning (&lt;7 days), "
            f"{risk_mix['ok']} still above 7 days. The 12 most urgent are shown."
        ),
        flow=flow_html,
        check_rows=check_rows,
        big_product=E(name(big["product_id"])) if big else "",
        big_qty=fmt_int(abs(big["delta_quantity"])) if big else "",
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


CSS = """
:root{color-scheme:light;--page:#f9f9f9;--surface:#ffffff;--ink:#191919;--ink2:#666666;--grid:#e7e7e7;--axis:#c2c2c2;
--border:rgba(11,11,11,.10);--series:#257de0;--good:#0aac23;--good-ink:#006c10;--warning:#fbb315;--critical:#dc3c3d;--code:#f3f3f3}
@media (prefers-color-scheme:dark){:root{color-scheme:dark;--page:#0b0b0b;--surface:#191919;--ink:#efefef;--ink2:#9c9c9c;
--grid:#303030;--axis:#474747;--border:rgba(255,255,255,.10);--series:#338ced;--good-ink:#53c556;--code:#222}}
*{box-sizing:border-box}body{margin:0;background:var(--page);color:var(--ink);font:15px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif}
main{max-width:1120px;margin:0 auto;padding:32px 20px 64px}
h1{font-size:28px;margin:0 0 4px}h2{font-size:20px;margin:40px 0 4px}h3{font-size:16px;margin:0 0 6px}
p{margin:6px 0}.lede{color:var(--ink2);max-width:780px}.muted{color:var(--ink2)}.small{font-size:12px}
.mono{font-family:ui-monospace,Consolas,monospace;font-size:13px}
.card{background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:18px 20px;margin-top:14px}
.meta{display:flex;gap:18px;flex-wrap:wrap;color:var(--ink2);font-size:13px;margin-top:8px}
.verdict{display:flex;align-items:center;gap:14px;border-radius:12px;padding:16px 20px;margin-top:20px;font-size:18px;font-weight:600;border:1px solid var(--border);background:var(--surface)}
.verdict .icon{display:inline-grid;place-items:center;width:34px;height:34px;border-radius:50%;color:#fff;font-size:18px}
.verdict.ok .icon{background:var(--good)}.verdict.bad .icon{background:var(--critical)}
.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;margin-top:14px}
.tile{background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:14px 16px}
.tile .v{font-size:28px;font-weight:650;line-height:1.1}.tile .l{color:var(--ink2);font-size:13px;margin-top:4px}
.flow{display:flex;align-items:stretch;gap:6px;overflow-x:auto;padding:4px 0}
.stage{flex:1 1 0;min-width:140px;background:var(--surface);border:1px solid var(--border);border-radius:10px;padding:12px}
.stage-name{font-weight:650;font-size:13px;text-transform:uppercase;letter-spacing:.04em;color:var(--ink2)}
.stage-num{font-size:15px;font-weight:600;margin:6px 0}.arrow{align-self:center;color:var(--ink2);font-size:20px}
table{width:100%;border-collapse:collapse;font-size:14px}th{text-align:left;color:var(--ink2);font-weight:600;font-size:12px;text-transform:uppercase;letter-spacing:.03em}
th,td{padding:9px 10px;border-bottom:1px solid var(--grid);vertical-align:top}.num{text-align:right;font-variant-numeric:tabular-nums}
.badge{display:inline-flex;align-items:center;gap:5px;white-space:nowrap;font-size:12px;font-weight:600;padding:2px 9px;border-radius:999px;border:1px solid var(--border)}
.badge.good{color:var(--good-ink)}.badge.good span{color:var(--good)}.badge.critical{color:var(--critical)}
.badge.warning span{color:var(--warning)}.badge.neutral{color:var(--ink2)}
.story{display:grid;grid-template-columns:1fr 1fr;gap:14px}@media (max-width:820px){.story{grid-template-columns:1fr}}
.callout{border-left:4px solid var(--critical);padding-left:14px}.callout.good{border-left-color:var(--good)}
.bignum{font-size:40px;font-weight:700;line-height:1}
.chart{width:100%;height:auto;display:block}.chart .grid{stroke:var(--grid);stroke-width:1}.chart .axis{stroke:var(--axis);stroke-width:1}
.chart .tick{fill:var(--ink2);font-size:11px;font-variant-numeric:tabular-nums}.chart .mark{fill:var(--series)}
.chart .hit{fill:transparent}.chart .bar:hover .mark,.chart .bar:focus .mark{opacity:.75}.chart .bar:focus{outline:none}
#tip{position:fixed;pointer-events:none;background:var(--surface);border:1px solid var(--border);border-radius:8px;padding:6px 10px;font-size:13px;box-shadow:0 4px 16px rgba(0,0,0,.12);display:none}
#tip strong{display:block;font-size:15px}
.tableview{margin-top:8px;font-size:13px}.tableview summary{cursor:pointer;color:var(--ink2)}
.api{margin-top:12px}.api-req{display:flex;gap:8px;align-items:center}.method{font-weight:700;font-size:12px;color:var(--ink2)}
.api-status{margin-left:auto;font-weight:700;font-size:12px;padding:1px 8px;border-radius:6px;border:1px solid var(--border)}
.api-status.ok{color:var(--good-ink)}.api-status.bad{color:var(--critical)}
pre{background:var(--code);border-radius:8px;padding:12px;overflow:auto;font-size:12.5px;max-height:320px;margin:6px 0 0}
.grid2{display:grid;grid-template-columns:1fr 1fr;gap:14px}@media (max-width:820px){.grid2{grid-template-columns:1fr}}
ul.tight{margin:6px 0;padding-left:18px}ul.tight li{margin:3px 0}
footer{margin-top:40px;color:var(--ink2);font-size:13px}
a{color:var(--series)}
"""

JS = """
const tip=document.getElementById('tip');
function show(e,g){const r=g.getBoundingClientRect();tip.replaceChildren();
const v=document.createElement('strong');v.textContent=g.dataset.value;const l=document.createElement('span');
l.textContent='from '+g.dataset.label;tip.append(v,l);tip.style.display='block';
const x=e&&e.clientX?e.clientX:r.left+r.width/2, y=e&&e.clientY?e.clientY:r.top;
tip.style.left=Math.min(x+12,innerWidth-170)+'px';tip.style.top=(y-48)+'px';}
document.querySelectorAll('.bar').forEach(g=>{g.addEventListener('pointermove',e=>show(e,g));
g.addEventListener('focus',()=>show(null,g));g.addEventListener('pointerleave',()=>tip.style.display='none');
g.addEventListener('blur',()=>tip.style.display='none');});
"""

TEMPLATE = """<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Inventory Sync Pipeline — Run Report</title><style>{css}</style></head>
<body><main>
<h1>Real-Time Inventory Sync Engine — Run Report</h1>
<p class="lede">A real online retailer's trading day (<strong>{replay_date}</strong>, UCI Online Retail II) was replayed through the
live pipeline: Kafka → validation &amp; dedup → Spark Structured Streaming → Postgres → REST API. Every number below was read back
from the running system and checked against outcomes written down <em>before</em> the run.</p>
<div class="meta"><span>Generated {generated}</span><span>Run id <span class="mono">{run_id}</span></span><span>Times shown are the original 2011 times (the replay shifts them to "now")</span></div>

<div class="verdict {verdict_class}"><span class="icon" aria-hidden="true">{verdict_icon}</span>{verdict_text}</div>

<div class="tiles">
<div class="tile"><div class="v">{orders}</div><div class="l">real order lines ({invoices} invoices)</div></div>
<div class="tile"><div class="v">{events}</div><div class="l">stock changes written to the hot tier</div></div>
<div class="tile"><div class="v">{pairs}</div><div class="l">stock positions tracked ({products} products)</div></div>
<div class="tile"><div class="v">{end_to_end}</div><div class="l">replay start → last hot-tier write (includes Spark start-up)</div></div>
<div class="tile"><div class="v">{anomaly_count}</div><div class="l">anomalies flagged ({unfulfilled_count} unfulfilled, {spike_count} spike)</div></div>
<div class="tile"><div class="v">{reorder_count}</div><div class="l">products flagged for reorder</div></div>
</div>

<h2>How the data flowed</h2>
<p class="muted">Counts are for this run only.</p>
<div class="card">{flow}</div>

<h2>Correctness checks — expected vs. actual</h2>
<p class="muted">Expected values come from <span class="mono">sample_data/real/manifest.json</span>, written when the dataset was prepared.</p>
<div class="card"><table><thead><tr><th style="width:90px">Result</th><th style="width:42%">Check</th><th>Expected</th><th>Actual</th></tr></thead><tbody>{check_rows}</tbody></table></div>

<h2>What the pipeline caught</h2>
<div class="story">
<div class="card callout"><h3>A real 80,995-unit order</h3>
<div class="bignum">{big_qty}</div><p class="muted">units of “{big_product}” — invoice 581483 at {big_time} on 9 Dec 2011, cancelled 12 minutes later.</p>
<p>This is a genuine data-entry error in the source data. Accepted blindly, it would have wiped out the stock figure for this product and made
it look out of stock across the site. The validator's quantity rule (±1,000 per event) sent both the order's fulfilment and its
cancellation to the dead-letter queue. Stock was never touched, and the order was flagged for human review as unfulfilled.</p></div>
<div class="card"><h3>Dead-letter queue — quarantined, not crashed</h3>
<table><thead><tr><th>Reason</th><th class="num">Events</th><th>Example</th></tr></thead><tbody>{dlq_rows}</tbody></table>
<p class="small muted">The validator never stops on bad input. Each rejected event is kept with its reason so it can be fixed and replayed.</p></div>
</div>

<div class="card"><h3>Orders the warehouse never fulfilled</h3>
<p class="muted">Found by Spark's stream–stream join between <span class="mono">order.placed</span> and the fulfilment events. An order is flagged once the
watermark proves no fulfilment can still arrive within the 2-minute grace window.</p>
<table><thead><tr><th>Order line</th><th>Product</th><th>Warehouse</th><th class="num">Qty</th><th>Ordered</th><th>Why unfulfilled</th></tr></thead><tbody>{unfulfilled_rows}</tbody></table></div>

<h2>What the business gets: reorder recommendations</h2>
<p class="muted">Served live by <span class="mono">GET /reorder-recommendations</span>. Stock is the streaming position; demand is each product's real
28-day average. Reorder point = 7-day lead time + 3 days of safety stock.</p>
<p>{reorder_summary}</p>
<div class="card"><table><thead><tr><th>Product</th><th>Warehouse</th><th class="num">On hand</th><th class="num">Units / day</th><th class="num">Days left</th><th>Risk</th><th class="num">Reorder qty</th></tr></thead><tbody>{reorder_rows}</tbody></table></div>

<h2>The real trading day</h2>
<div class="card"><h3>Real order lines per 15 minutes, 9 Dec 2011</h3><p class="muted small">Source times. Hover or focus a bar for its value.</p>{chart}<p class="small">{peak_note}</p></div>

<h2>Live API responses</h2>
<p class="muted">Captured from the running FastAPI service when this report was generated.</p>
<div class="card">{api_blocks}</div>

<h2>What is real, what is modelled</h2>
<div class="grid2">
<div class="card callout good"><h3>Real (from the source data)</h3><ul class="tight">
<li>Every order line: invoice, product, quantity, minute-level timestamp, customer, country</li>
<li>Cancellations, replayed as returns that put stock back</li>
<li>Data-quality problems: the 80,995-unit error, {guests} guest lines with no customer id, non-product codes (postage, manual)</li>
<li>Each product's 28-day demand history, used for reorder maths</li></ul></div>
<div class="card callout"><h3>Modelled or injected (labelled)</h3><ul class="tight">
<li><strong>Warehouse</strong>: the retailer shipped from one site, so customers are routed to a regional centre (UK / EU / Nordic) by country</li>
<li><strong>Opening stock</strong>: stock levels aren't public. Each position starts with the day's demand plus 0.5–60 days of cover, based on real history</li>
<li><strong>Fulfilment delay</strong>: 10–90s after each order</li>
<li><strong>Faults</strong>: 10 dropped fulfilments, 20 duplicate redeliveries, 10 malformed or invalid events, each with a known expected outcome</li></ul></div>
</div>

<footer>Data: {citation} Licensed CC BY 4.0 — <a href="{source_url}">{source_url}</a>.
This report is generated by <span class="mono">scripts/generate_report.py</span> and needs no network access to view.</footer>
</main><div id="tip" role="tooltip"></div><script>{js}</script></body></html>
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
        call_api(f"/stockout-prediction/WH-UK/{showcase}"),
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
