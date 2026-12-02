"""Builds the demo dataset from REAL e-commerce transactions.

Source: "Online Retail II", UCI Machine Learning Repository (dataset 502) -
every transaction of a UK-based online retailer, Dec 2009 - Dec 2011.
Chen, D. (2012). DOI 10.24432/C5CG6D. Licensed CC BY 4.0, which allows
redistributing this derived slice with attribution (see manifest.json).

What is real vs. derived vs. injected - stated explicitly because no public
dataset publishes per-warehouse stock levels, and an interviewer will ask:

  REAL      every order line (invoice, product code + name, quantity,
            minute-resolution timestamp, customer, country), every
            cancellation (-> "return" event) and stock write-off
            (-> "adjustment" event), and the dataset's own data-quality
            errors (e.g. the 80,995-unit order on 2011-12-09).
  DERIVED   warehouse_id   - the retailer ships from one site; customers are
                             routed to a regional fulfilment centre by
                             country (see WAREHOUSE_BY_REGION).
            fulfilment lag - the data has invoice time, not pick/ship time;
                             each fulfilment confirms 10-90s after its order.
            opening stock  - modelled per warehouse/SKU as the replay day's
                             own demand plus N days of cover of that SKU's
                             REAL trailing-28-day demand (a standard
                             days-of-cover policy; N varies per SKU).
  INJECTED  a small, labelled set of faults (dropped fulfilments, duplicate
            redeliveries, malformed messages) so every safety net in the
            pipeline has something to catch. Expected outcomes are written
            to manifest.json *before* the run, so the report can check
            expected vs. actual instead of just printing whatever happened.

Usage:
    python scripts/prepare_real_data.py                  # downloads ~45MB once
    python scripts/prepare_real_data.py --replay-date 2011-12-08
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import random
import re
import sys
import uuid
import zipfile
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.request import urlopen

sys.path.insert(0, str(Path(__file__).parent))
from xlsx_stream import excel_serial_to_datetime, iter_rows  # noqa: E402

ROOT = Path(__file__).parent.parent
RAW_ZIP = ROOT / "data" / "raw" / "online_retail_II.zip"
OUT_DIR = ROOT / "sample_data" / "real"
SOURCE_URL = "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"

# Real product codes are 5 digits plus an optional variant letter (85123A).
# Everything else in StockCode is a non-inventory line - POST (postage),
# DOT (dotcom postage), M (manual), BANK CHARGES, AMAZONFEE, gift vouchers -
# and must never touch stock levels.
PRODUCT_CODE = re.compile(r"^\d{5}[A-Za-z]{0,2}$")

EU_COUNTRIES = {
    "Austria", "Belgium", "Cyprus", "Czech Republic", "Denmark", "European Community",
    "Finland", "France", "Germany", "Greece", "Italy", "Lithuania", "Malta",
    "Netherlands", "Poland", "Portugal", "Spain", "Sweden",
}
NORDIC_NON_EU = {"Norway", "Iceland"}
UK_AND_IRELAND = {"United Kingdom", "EIRE", "Channel Islands"}

SEED = 20111209
NAMESPACE = uuid.UUID("5d1f7c0e-3f6b-4f8e-9a51-0c2b7a1d9e42")

# Fault-injection volumes: small on purpose, each one demonstrates a
# specific safety net and has exactly one expected outcome.
DROPPED_FULFILMENTS = 10
DUPLICATE_REDELIVERIES = 20


def warehouse_for(country: str) -> str:
    if country in UK_AND_IRELAND:
        return "WH-UK"
    if country in EU_COUNTRIES:
        return "WH-EU"
    if country in NORDIC_NON_EU:
        return "WH-NORDIC"
    return "WH-INTL"


def _stable_fraction(*parts: str) -> float:
    """Deterministic pseudo-random number in [0, 1) - same input, same output
    on every machine, so the dataset is byte-for-byte reproducible."""
    digest = hashlib.sha256("|".join(parts).encode()).digest()
    return int.from_bytes(digest[:8], "big") / 2**64


def _event_id(idempotency_key: str) -> str:
    return str(uuid.uuid5(NAMESPACE, idempotency_key))


def download_if_missing() -> None:
    if RAW_ZIP.exists():
        return
    RAW_ZIP.parent.mkdir(parents=True, exist_ok=True)
    print(f"downloading {SOURCE_URL} (~45MB, one time) ...", flush=True)
    with urlopen(SOURCE_URL, timeout=300) as resp:
        RAW_ZIP.write_bytes(resp.read())


def read_transactions(start: date, end: date) -> list[dict]:
    """Streams the workbook and keeps only lines with start <= day <= end."""
    with zipfile.ZipFile(RAW_ZIP) as outer:
        xlsx = io.BytesIO(outer.read(outer.namelist()[0]))
    rows = []
    for i, row in enumerate(iter_rows(xlsx, "Year 2010-2011")):
        if i == 0:
            continue
        invoice, code, description, quantity, invoice_date, price, customer, country = (row + [None] * 8)[:8]
        if invoice_date is None or quantity is None:
            continue
        ts = excel_serial_to_datetime(invoice_date).replace(second=0, microsecond=0)
        if not (start <= ts.date() <= end):
            continue
        rows.append(
            {
                "invoice": str(int(invoice)) if isinstance(invoice, float) else str(invoice),
                "stock_code": str(int(code)) if isinstance(code, float) else str(code),
                "description": (description or "").strip(),
                "quantity": int(quantity),
                "ts": ts,
                "customer_id": str(int(customer)) if isinstance(customer, float) else None,
                "country": country or "Unknown",
            }
        )
    return rows


def build(replay_day: date, history_days: int, max_valid_quantity: int) -> dict:
    history_start = replay_day - timedelta(days=history_days)
    rows = read_transactions(history_start, replay_day)
    history = [r for r in rows if r["ts"].date() < replay_day]
    day = [r for r in rows if r["ts"].date() == replay_day]
    if not day:
        raise SystemExit(f"no transactions on {replay_day}")

    skipped_non_product = sum(1 for r in day if not PRODUCT_CODE.match(r["stock_code"]))
    day = [r for r in day if PRODUCT_CODE.match(r["stock_code"])]

    products: dict[str, str] = {}
    orders: list[dict] = []
    deltas: list[dict] = []
    line_numbers: dict[str, int] = defaultdict(int)

    for r in day:
        products[r["stock_code"]] = r["description"]
        warehouse_id = warehouse_for(r["country"])
        line_numbers[r["invoice"]] += 1
        line_ref = f"{r['invoice']}-{line_numbers[r['invoice']]:03d}"
        is_cancellation = r["invoice"].startswith("C")

        if not is_cancellation and r["quantity"] > 0:
            order_id = f"INV{line_ref}"
            orders.append(
                {
                    "order_id": order_id,
                    "idempotency_key": f"order:{order_id}",
                    "warehouse_id": warehouse_id,
                    "product_id": r["stock_code"],
                    "quantity": r["quantity"],
                    "customer_id": r["customer_id"] or "GUEST",
                    "order_timestamp": r["ts"].isoformat(),
                }
            )
            lag_seconds = 10 + int(_stable_fraction("lag", order_id) * 80)
            key = f"fulfil:{order_id}"
            deltas.append(
                {
                    "event_id": _event_id(key),
                    "idempotency_key": key,
                    "warehouse_id": warehouse_id,
                    "product_id": r["stock_code"],
                    "delta_quantity": -r["quantity"],
                    "event_type": "sale",
                    "event_timestamp": (r["ts"] + timedelta(seconds=lag_seconds)).isoformat(),
                    "source_system": "uci-online-retail-ii",
                    "order_id": order_id,
                }
            )
        elif r["quantity"] != 0:
            # Cancelled invoice line -> goods come back into stock; a
            # negative non-cancellation line is a real stock write-off
            # (damaged / lost / found) recorded by the retailer.
            event_type = "return" if is_cancellation else "adjustment"
            delta = abs(r["quantity"]) if is_cancellation else r["quantity"]
            key = f"{event_type}:{line_ref}"
            deltas.append(
                {
                    "event_id": _event_id(key),
                    "idempotency_key": key,
                    "warehouse_id": warehouse_id,
                    "product_id": r["stock_code"],
                    "delta_quantity": delta,
                    "event_type": event_type,
                    "event_timestamp": r["ts"].isoformat(),
                    "source_system": "uci-online-retail-ii",
                }
            )

    rng = random.Random(SEED)

    # --- Real data-quality failures: the validator must reject these ------
    real_dq_rejects = [d for d in deltas if abs(d["delta_quantity"]) > max_valid_quantity]
    real_dq_keys = {d["idempotency_key"] for d in real_dq_rejects}

    # --- Injected fault 1: fulfilments that never arrive ------------------
    # Simulates a WMS webhook outage. Chosen from orders whose fulfilment
    # would otherwise be valid, and not in the last 15 minutes of the day,
    # so each one has a clear, single expected outcome.
    last_ts = max(datetime.fromisoformat(o["order_timestamp"]) for o in orders)
    droppable = [
        d
        for d in deltas
        if d["event_type"] == "sale"
        and d["idempotency_key"] not in real_dq_keys
        and datetime.fromisoformat(d["event_timestamp"]) < last_ts - timedelta(minutes=15)
    ]
    dropped = rng.sample(droppable, DROPPED_FULFILMENTS)
    dropped_keys = {d["idempotency_key"] for d in dropped}
    deltas = [d for d in deltas if d["idempotency_key"] not in dropped_keys]
    real_dq_order_ids = {d["order_id"] for d in real_dq_rejects if d.get("order_id")}
    expected_unfulfilled = sorted({d["order_id"] for d in dropped} | real_dq_order_ids)

    # --- Injected faults 2-6: things the validator must catch -------------
    valid_sales = [d for d in deltas if d["event_type"] == "sale" and d["idempotency_key"] not in real_dq_keys]
    template = dict(valid_sales[0])
    faults: list[dict] = []
    for d in rng.sample(valid_sales, DUPLICATE_REDELIVERIES):
        faults.append({"kind": "duplicate_redelivery", "expected": "dropped_as_duplicate", "event": d})
    for i, raw in enumerate(['{"warehouse_id": "WH-UK", "product_id"', "\x00\x01\x02 binary garbage", "not json at all"]):
        faults.append({"kind": "malformed_json", "expected": "dlq:invalid_json", "raw": raw, "label": f"garbage-{i}"})
    for i in range(2):
        e = {k: v for k, v in template.items() if k != "warehouse_id"}
        e["idempotency_key"] = e["event_id"] = f"FAULT-missing-field-{i}"
        faults.append({"kind": "missing_required_field", "expected": "dlq:schema_validation_failed", "event": e})
    for i in range(2):
        e = dict(template, event_type="transfer", idempotency_key=f"FAULT-unknown-type-{i}")
        faults.append({"kind": "unknown_event_type", "expected": "dlq:failed_great_expectations_check", "event": e})
    e = dict(template, delta_quantity=0, idempotency_key="FAULT-zero-quantity-0")
    faults.append({"kind": "zero_quantity", "expected": "dlq:failed_great_expectations_check", "event": e})
    for i in range(2):
        e = dict(template, idempotency_key=f"FAULT-future-timestamp-{i}")
        faults.append(
            {
                "kind": "future_timestamp",
                "expected": "dlq:event_timestamp_too_far_in_future",
                "event": e,
                # Applied at load time (relative to "now"), not baked in.
                "future_offset_hours": 6,
            }
        )
    for f in faults:
        if "event" in f and f["kind"] != "duplicate_redelivery":
            f["event"]["event_id"] = _event_id(f["event"]["idempotency_key"])
            f["event"].pop("order_id", None)
            f["event"]["source_system"] = "fault-injector"

    # --- Opening stock snapshot ------------------------------------------
    trailing_demand: dict[tuple[str, str], int] = defaultdict(int)
    for r in history:
        if PRODUCT_CODE.match(r["stock_code"]) and not r["invoice"].startswith("C") and 0 < r["quantity"] <= max_valid_quantity:
            trailing_demand[(warehouse_for(r["country"]), r["stock_code"])] += r["quantity"]

    replay_outflow: dict[tuple[str, str], int] = defaultdict(int)
    touched: set[tuple[str, str]] = set()
    for d in deltas:
        pair = (d["warehouse_id"], d["product_id"])
        touched.add(pair)
        if d["idempotency_key"] not in real_dq_keys and d["delta_quantity"] < 0:
            replay_outflow[pair] += -d["delta_quantity"]
    for d in dropped:
        touched.add((d["warehouse_id"], d["product_id"]))

    # Days of cover left at the END of the replay day. Skewed so most SKUs
    # are comfortably stocked and a realistic minority are running low -
    # which is what makes reorder recommendations meaningful.
    # ~14% of SKUs end the day under 10 days of cover (the reorder point:
    # 7-day lead time + 3 days safety stock in api/rules.py), ~7% under 3.
    cover_choices = [0.5, 1, 2, 4, 7, 12, 20, 30, 45, 60]
    cover_weights = [2, 2, 3, 3, 4, 14, 20, 22, 16, 14]
    opening_stock = []
    for pair in sorted(touched):
        avg_daily = trailing_demand[pair] / history_days
        cover_days = rng.choices(cover_choices, cover_weights)[0]
        if avg_daily > 0:
            buffer = math.ceil(avg_daily * cover_days)
        else:
            buffer = rng.randint(0, 24)  # new SKU: no history to size from
        opening_stock.append(
            {
                "warehouse_id": pair[0],
                "product_id": pair[1],
                "quantity_on_hand": replay_outflow[pair] + buffer,
                "trailing_28d_avg_daily_demand": round(avg_daily, 2),
                "modelled_days_of_cover": cover_days,
            }
        )

    deltas.sort(key=lambda d: d["event_timestamp"])
    orders.sort(key=lambda o: o["order_timestamp"])
    valid_deltas = [d for d in deltas if d["idempotency_key"] not in real_dq_keys]

    expected_spikes = _expected_volume_spikes(valid_deltas)

    manifest = {
        "dataset": "real",
        "source": {
            "name": "Online Retail II",
            "publisher": "UCI Machine Learning Repository (dataset id 502)",
            "citation": "Chen, D. (2012). Online Retail II [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5CG6D",
            "license": "CC BY 4.0",
            "url": "https://archive.ics.uci.edu/dataset/502/online+retail+ii",
        },
        "replay_date": replay_day.isoformat(),
        "history_days_for_stock_model": history_days,
        "real_counts": {
            "invoice_lines_on_day": len(day) + skipped_non_product,
            "non_product_lines_skipped": skipped_non_product,
            "orders": len(orders),
            "invoices": len({o["order_id"].split("-")[0] for o in orders}),
            "customers": len({o["customer_id"] for o in orders if o["customer_id"] != "GUEST"}),
            "guest_order_lines": sum(1 for o in orders if o["customer_id"] == "GUEST"),
            "products": len(products),
            "warehouse_product_pairs": len(touched),
            "deltas_by_type": _count_by(deltas, "event_type"),
            "orders_by_warehouse": _count_by(orders, "warehouse_id"),
            "first_event": min(o["order_timestamp"] for o in orders),
            "last_event": max(d["event_timestamp"] for d in deltas),
        },
        "real_data_quality_rejects": [
            {
                "idempotency_key": d["idempotency_key"],
                "product_id": d["product_id"],
                "description": products[d["product_id"]],
                "delta_quantity": d["delta_quantity"],
                "event_type": d["event_type"],
                "event_timestamp": d["event_timestamp"],
            }
            for d in real_dq_rejects
        ],
        "injected": {
            "dropped_fulfilments": [d["order_id"] for d in dropped],
            "faults_by_kind": _count_by(faults, "kind"),
        },
        "expected": {
            "deltas_sent_from_source": len(deltas),
            "deltas_reaching_hot_tier": len(valid_deltas),
            "duplicates_dropped": DUPLICATE_REDELIVERIES,
            "dlq_by_reason": _expected_dlq(real_dq_rejects, faults),
            "unfulfilled_order_ids": expected_unfulfilled,
            "volume_spikes": expected_spikes,
        },
    }

    return {
        "orders": orders,
        "deltas": deltas,
        "faults": faults,
        "opening_stock": opening_stock,
        "products": products,
        "manifest": manifest,
    }


def _expected_volume_spikes(valid_deltas: list[dict]) -> list[dict]:
    """Applies spark/anomaly_detection.py's own rule to the source data in
    batch, so the streaming result can be checked against it. Windows are
    5-minute tumbling windows aligned to the clock; the loader shifts
    timestamps by a whole multiple of 5 minutes so alignment is preserved."""
    sys.path.insert(0, str(ROOT))
    from spark.anomaly_detection import EVENT_COUNT_THRESHOLD, NET_DELTA_THRESHOLD

    windows: dict[tuple, list[int]] = defaultdict(lambda: [0, 0])
    for d in valid_deltas:
        ts = datetime.fromisoformat(d["event_timestamp"])
        start = ts.replace(minute=ts.minute - ts.minute % 5, second=0, microsecond=0)
        w = windows[(d["warehouse_id"], d["product_id"], start.isoformat())]
        w[0] += d["delta_quantity"]
        w[1] += 1
    return [
        {"warehouse_id": k[0], "product_id": k[1], "window_start_source_time": k[2], "net_delta": v[0], "event_count": v[1]}
        for k, v in sorted(windows.items())
        if abs(v[0]) > NET_DELTA_THRESHOLD or v[1] > EVENT_COUNT_THRESHOLD
    ]


def _expected_dlq(real_dq_rejects: list[dict], faults: list[dict]) -> dict[str, int]:
    counts: dict[str, int] = defaultdict(int)
    counts["failed_great_expectations_check"] += len(real_dq_rejects)
    for f in faults:
        if f["expected"].startswith("dlq:"):
            counts[f["expected"][4:]] += 1
    return dict(sorted(counts.items()))


def _count_by(items: list[dict], field: str) -> dict[str, int]:
    counts: dict[str, int] = defaultdict(int)
    for item in items:
        counts[item[field]] += 1
    return dict(sorted(counts.items()))


def write_outputs(result: dict) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for name in ("orders", "deltas", "faults", "opening_stock"):
        with (OUT_DIR / f"{name}.jsonl").open("w", encoding="utf-8", newline="\n") as f:
            for item in result[name]:
                f.write(json.dumps(item, ensure_ascii=False) + "\n")
    (OUT_DIR / "products.json").write_text(
        json.dumps(dict(sorted(result["products"].items())), indent=1, ensure_ascii=False), encoding="utf-8"
    )
    (OUT_DIR / "manifest.json").write_text(json.dumps(result["manifest"], indent=2), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--replay-date", default="2011-12-09", help="Real trading day to replay (YYYY-MM-DD).")
    parser.add_argument("--history-days", type=int, default=28, help="Trailing days used to model opening stock.")
    args = parser.parse_args()

    sys.path.insert(0, str(ROOT))
    import yaml

    rules = yaml.safe_load((ROOT / "validation" / "validation_rules.yml").read_text())
    download_if_missing()
    result = build(date.fromisoformat(args.replay_date), args.history_days, rules["delta_quantity"]["max"])
    write_outputs(result)

    m = result["manifest"]
    print(f"real trading day {m['replay_date']}: {m['real_counts']['orders']} order lines, "
          f"{len(result['deltas'])} inventory deltas, {m['real_counts']['products']} products")
    print(f"real data-quality rejects expected: {len(m['real_data_quality_rejects'])}")
    print(f"injected faults: {m['injected']['faults_by_kind']}, dropped fulfilments: {len(m['injected']['dropped_fulfilments'])}")
    print(f"expected unfulfilled orders: {len(m['expected']['unfulfilled_order_ids'])}, "
          f"expected volume spikes: {len(m['expected']['volume_spikes'])}")
    print(f"wrote {OUT_DIR.relative_to(ROOT)}/")


if __name__ == "__main__":
    main()
