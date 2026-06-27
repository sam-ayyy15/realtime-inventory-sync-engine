"""Rule-based anomaly checks (no ML - this is a data engineering project, not
data science, per the project guidelines).
"""

from __future__ import annotations

import uuid

# Thresholds are deliberately simple, fixed constants rather than learned: a
# window's net delta or event count outside these bounds is anomalous enough
# to be worth a human or downstream alert looking at.
NET_DELTA_THRESHOLD = 200
EVENT_COUNT_THRESHOLD = 30


def detect_window_anomalies(window_aggregates: list[dict]) -> list[dict]:
    """Flags tumbling-window aggregates with an implausible volume spike."""
    anomalies = []
    for agg in window_aggregates:
        reasons = []
        if abs(agg["net_delta"]) > NET_DELTA_THRESHOLD:
            reasons.append(f"net_delta {agg['net_delta']} exceeds threshold {NET_DELTA_THRESHOLD}")
        if agg["event_count"] > EVENT_COUNT_THRESHOLD:
            reasons.append(f"event_count {agg['event_count']} exceeds threshold {EVENT_COUNT_THRESHOLD}")

        if reasons:
            window_start = agg["window_start"]
            anomalies.append(
                {
                    "anomaly_id": str(uuid.uuid4()),
                    "dedup_key": f"volume_spike:{agg['warehouse_id']}:{agg['product_id']}:{window_start}",
                    "anomaly_type": "volume_spike",
                    "warehouse_id": agg["warehouse_id"],
                    "product_id": agg["product_id"],
                    "window_start": window_start,
                    "details": {
                        "net_delta": agg["net_delta"],
                        "event_count": agg["event_count"],
                        "reasons": reasons,
                    },
                }
            )
    return anomalies


def detect_unfulfilled_orders(unmatched_orders: list[dict]) -> list[dict]:
    """Flags orders with no matching inventory-decrement event.

    Comes from the order.placed <-> warehouse.inventory.delta stream join:
    an order that never shows up as a "sale" delta means the warehouse
    management system likely failed to sync the fulfillment.
    """
    anomalies = []
    for order in unmatched_orders:
        anomalies.append(
            {
                "anomaly_id": str(uuid.uuid4()),
                "dedup_key": f"unfulfilled_order:{order['order_id']}",
                "anomaly_type": "unfulfilled_order",
                "warehouse_id": order["warehouse_id"],
                "product_id": order["product_id"],
                "window_start": None,
                "details": {
                    "order_id": order["order_id"],
                    "quantity": order["quantity"],
                    "order_timestamp": str(order["order_timestamp"]),
                },
            }
        )
    return anomalies
