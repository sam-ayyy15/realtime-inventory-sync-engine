"""Rule-based anomaly checks with fixed, explainable thresholds."""

from __future__ import annotations

import uuid

# Per 5-minute window, per warehouse/product.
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
    """Turns orders left unmatched by the fulfilment join into anomalies."""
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
