"""Replays the real-transaction demo dataset (sample_data/real/, built by
scripts/prepare_real_data.py) into the live pipeline.

Order of operations, and why:
  1. Opening stock snapshot + demand baseline -> Postgres. The standard
     "snapshot, then stream changes" bootstrap (the same idea as a CDC
     tool's initial snapshot): the stream only carries *changes*, so the
     starting position must exist before the first change is applied.
  2. Every real order -> order.placed, every real inventory delta ->
     warehouse.inventory.delta, interleaved in true event-time order.
  3. The labelled injected faults (duplicates, malformed payloads...).
  4. Two heartbeat events on a reserved WH-SYSTEM warehouse. A bounded
     replay has no "next" event to push Spark's event-time watermark past
     the last few orders' 2-minute fulfilment grace window, so without
     them those orders would sit in join state forever (the same reason
     stream processors offer idle-source heartbeats/punctuation).

Timestamps are shifted so the replayed day ends at ~now (keeping data
inside validation's future-skew bound and Spark's watermark). The shift is
a whole multiple of 5 minutes so 5-minute tumbling windows group exactly
the same events they would have on the original clock - which is what lets
the report check streaming results against a batch recomputation.

Every id gets a per-run suffix so re-running without a reset behaves like
an independent batch of traffic instead of being deduped away.

Usage (stack up, validator + Spark running):
    python scripts/load_real_data.py
"""

from __future__ import annotations

import argparse
import json
import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
import psycopg2.extras
from dotenv import load_dotenv
from kafka import KafkaProducer

ROOT = Path(__file__).parent.parent
DATA_DIR = ROOT / "sample_data" / "real"
RUN_FILE = ROOT / ".run" / "last_load.json"
DELTA_TOPIC = "warehouse.inventory.delta"
ORDER_TOPIC = "order.placed"
WINDOW = timedelta(minutes=5)
NAMESPACE = uuid.UUID("5d1f7c0e-3f6b-4f8e-9a51-0c2b7a1d9e42")

load_dotenv(ROOT / ".env")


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


def load_snapshot(opening_stock: list[dict], lookback_days: int) -> None:
    """Upserts opening stock (SET, not +=: a snapshot is an absolute
    position) and the real trailing-demand baseline."""
    conn = pg_connect()
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                """
                INSERT INTO inventory_current (warehouse_id, product_id, quantity_on_hand, last_updated)
                VALUES %s
                ON CONFLICT (warehouse_id, product_id) DO UPDATE SET
                    quantity_on_hand = EXCLUDED.quantity_on_hand,
                    last_updated = now()
                """,
                [(s["warehouse_id"], s["product_id"], s["quantity_on_hand"]) for s in opening_stock],
                template="(%s, %s, %s, now())",
            )
            psycopg2.extras.execute_values(
                cur,
                """
                INSERT INTO demand_baseline (warehouse_id, product_id, avg_daily_demand, lookback_days)
                VALUES %s
                ON CONFLICT (warehouse_id, product_id) DO UPDATE SET
                    avg_daily_demand = EXCLUDED.avg_daily_demand,
                    lookback_days = EXCLUDED.lookback_days,
                    computed_at = now()
                """,
                [
                    (s["warehouse_id"], s["product_id"], s["trailing_28d_avg_daily_demand"], lookback_days)
                    for s in opening_stock
                ],
            )
        conn.commit()
    finally:
        conn.close()


def build_producer(broker: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=broker,
        # Pinned for the same reason as producers/: kafka-python-ng's
        # automatic broker API-version probe is flaky against Redpanda.
        api_version=(3, 4, 1),
        key_serializer=lambda k: k.encode("utf-8"),
        linger_ms=20,
    )


def _shift(ts: str, shift: timedelta) -> str:
    parsed = datetime.fromisoformat(ts)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)  # source data is UK time, Dec = UTC
    return (parsed + shift).isoformat()


def _tag(value: str, nonce: str) -> str:
    return f"{value}:{nonce}"


def _event_id(key: str) -> str:
    # inventory_events.event_id is a UUID column; derive it from the run-
    # tagged idempotency key so a duplicate redelivery keeps the same id.
    return str(uuid.uuid5(NAMESPACE, key))


def _encode(record: dict) -> bytes:
    return json.dumps(record).encode("utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--broker", default=os.environ.get("KAFKA_BROKER", "localhost:19092"))
    args = parser.parse_args()

    manifest = json.loads((DATA_DIR / "manifest.json").read_text())
    orders = read_jsonl("orders.jsonl")
    deltas = read_jsonl("deltas.jsonl")
    faults = read_jsonl("faults.jsonl")
    opening_stock = read_jsonl("opening_stock.jsonl")

    nonce = uuid.uuid4().hex[:8]
    started_at = datetime.now(timezone.utc)

    # Shift by whole 5-minute windows (see module docstring).
    last_source_ts = max(
        datetime.fromisoformat(d["event_timestamp"]).replace(tzinfo=timezone.utc) for d in deltas
    )
    windows = (started_at - last_source_ts) // WINDOW
    shift = WINDOW * windows

    load_snapshot(opening_stock, manifest["history_days_for_stock_model"])
    print(f"opening stock snapshot loaded for {len(opening_stock)} warehouse/product pairs", flush=True)

    timeline: list[tuple[str, str, str, dict]] = []
    for o in orders:
        tagged = dict(o, order_id=_tag(o["order_id"], nonce), idempotency_key=_tag(o["idempotency_key"], nonce))
        tagged["order_timestamp"] = _shift(o["order_timestamp"], shift)
        timeline.append((tagged["order_timestamp"], ORDER_TOPIC, o["warehouse_id"], tagged))
    for d in deltas:
        key = _tag(d["idempotency_key"], nonce)
        tagged = dict(d, idempotency_key=key, event_id=_event_id(key))
        tagged["event_timestamp"] = _shift(d["event_timestamp"], shift)
        if d.get("order_id"):
            tagged["order_id"] = _tag(d["order_id"], nonce)
        timeline.append((tagged["event_timestamp"], DELTA_TOPIC, d["warehouse_id"], tagged))
    timeline.sort(key=lambda row: row[0])

    producer = build_producer(args.broker)
    send_started = time.time()
    for _, topic, key, record in timeline:
        producer.send(topic, key=key, value=_encode(record))
    producer.flush()

    for fault in faults:
        if fault["kind"] == "malformed_json":
            producer.send(DELTA_TOPIC, key="WH-UK", value=fault["raw"].encode("utf-8"))
            continue
        event = dict(fault["event"])
        key = _tag(event["idempotency_key"], nonce)
        event.update(idempotency_key=key, event_id=_event_id(key))
        if event.get("order_id"):
            event["order_id"] = _tag(event["order_id"], nonce)
        if "future_offset_hours" in fault:
            event["event_timestamp"] = (datetime.now(timezone.utc) + timedelta(hours=fault["future_offset_hours"])).isoformat()
        else:
            event["event_timestamp"] = _shift(event["event_timestamp"], shift)
        producer.send(DELTA_TOPIC, key=event.get("warehouse_id", "WH-UK"), value=_encode(event))
    producer.flush()

    # Heartbeat: a matched order+fulfilment on WH-SYSTEM, 4.5 minutes past
    # the last real event. Spark's watermark = max event time - 2 min, and an
    # order is only declared unfulfilled once the watermark passes
    # order time + 2-minute grace, so this releases every real order. The
    # restock first keeps WH-SYSTEM's stock at exactly 0 afterwards.
    heartbeat_ts = (last_source_ts + shift + timedelta(minutes=4, seconds=30)).isoformat()
    hb_order_id = _tag("HEARTBEAT", nonce)
    for record in (
        {"event_type": "restock", "delta_quantity": 1, "idempotency_key": _tag("heartbeat:restock", nonce)},
        {"event_type": "sale", "delta_quantity": -1, "idempotency_key": _tag("heartbeat:sale", nonce), "order_id": hb_order_id},
    ):
        record.update(
            event_id=_event_id(record["idempotency_key"]),
            warehouse_id="WH-SYSTEM",
            product_id="HEARTBEAT",
            event_timestamp=heartbeat_ts,
            source_system="pipeline-heartbeat",
        )
        producer.send(DELTA_TOPIC, key="WH-SYSTEM", value=_encode(record))
    producer.send(
        ORDER_TOPIC,
        key="WH-SYSTEM",
        value=_encode(
            {
                "order_id": hb_order_id,
                "idempotency_key": _tag("order:HEARTBEAT", nonce),
                "warehouse_id": "WH-SYSTEM",
                "product_id": "HEARTBEAT",
                "quantity": 1,
                "customer_id": "pipeline-heartbeat",
                "order_timestamp": heartbeat_ts,
            }
        ),
    )
    producer.flush()
    producer.close()
    send_seconds = time.time() - send_started

    RUN_FILE.parent.mkdir(exist_ok=True)
    RUN_FILE.write_text(
        json.dumps(
            {
                "dataset": "real",
                "nonce": nonce,
                "started_at": started_at.isoformat(),
                "send_seconds": round(send_seconds, 2),
                "time_shift_seconds": shift.total_seconds(),
                "orders_sent": len(orders) + 1,
                "deltas_sent": len(deltas) + len(faults) + 2,
                "heartbeat_deltas": 2,
            },
            indent=2,
        )
    )

    print(f"replayed real trading day {manifest['replay_date']} as run {nonce}:", flush=True)
    print(f"  {len(orders)} real orders -> {ORDER_TOPIC}", flush=True)
    print(f"  {len(deltas)} real inventory deltas -> {DELTA_TOPIC}", flush=True)
    print(f"  {len(faults)} labelled injected faults (duplicates, malformed, future-dated...)", flush=True)
    print(f"  sent in {send_seconds:.1f}s; timestamps shifted +{shift} so the day ends at ~now", flush=True)


if __name__ == "__main__":
    main()
