"""Reorder and stockout rules.

Standard inventory formulas: average daily demand, days of stock left, and
reorder point = lead-time demand + safety stock.
"""

from __future__ import annotations

CRITICAL_DAYS_THRESHOLD = 3
WARNING_DAYS_THRESHOLD = 7

DEFAULT_LEAD_TIME_DAYS = 7
DEFAULT_SAFETY_STOCK_DAYS = 3


def avg_daily_consumption(total_sold_quantity: float, lookback_days: int) -> float:
    """Average units sold per day over the lookback window."""
    if lookback_days <= 0:
        return 0.0
    return max(total_sold_quantity, 0.0) / lookback_days


def effective_daily_demand(
    baseline_daily_demand: float | None, recent_total_sold: float, lookback_days: int
) -> tuple[float, str]:
    """Returns the daily demand to use and where it came from.

    Prefers the historical baseline, since a few hours of sales are too
    noisy to extrapolate. Products without history fall back to recent sales.
    """
    if baseline_daily_demand is not None and baseline_daily_demand > 0:
        return float(baseline_daily_demand), "historical_baseline"
    return avg_daily_consumption(recent_total_sold, lookback_days), "hot_tier_recent_sales"


def days_until_stockout(quantity_on_hand: int, daily_consumption: float) -> float | None:
    """Days until stock runs out at the current rate, or None with no demand."""
    if daily_consumption <= 0:
        return None
    return max(quantity_on_hand, 0) / daily_consumption


def stockout_risk_level(days_remaining: float | None) -> str:
    if days_remaining is None:
        return "not_at_risk"
    if days_remaining < CRITICAL_DAYS_THRESHOLD:
        return "critical"
    if days_remaining < WARNING_DAYS_THRESHOLD:
        return "warning"
    return "ok"


def reorder_point(
    daily_consumption: float,
    lead_time_days: int = DEFAULT_LEAD_TIME_DAYS,
    safety_stock_days: int = DEFAULT_SAFETY_STOCK_DAYS,
) -> float:
    """Reorder point = lead-time demand + safety stock."""
    return daily_consumption * (lead_time_days + safety_stock_days)


def needs_reorder(
    quantity_on_hand: int,
    daily_consumption: float,
    lead_time_days: int = DEFAULT_LEAD_TIME_DAYS,
    safety_stock_days: int = DEFAULT_SAFETY_STOCK_DAYS,
) -> bool:
    if daily_consumption <= 0:
        return False
    return quantity_on_hand <= reorder_point(daily_consumption, lead_time_days, safety_stock_days)


def reorder_priority(days_remaining: float | None, quantity_on_hand: int) -> tuple[float, int]:
    """Sort key, most urgent first.

    Ties on days remaining (e.g. several products at 0) are broken by
    quantity on hand, so the largest shortfall comes first.
    """
    return (days_remaining if days_remaining is not None else float("inf"), quantity_on_hand)


def recommended_reorder_quantity(
    quantity_on_hand: int,
    daily_consumption: float,
    lead_time_days: int = DEFAULT_LEAD_TIME_DAYS,
    safety_stock_days: int = DEFAULT_SAFETY_STOCK_DAYS,
) -> int:
    """Units needed to bring stock back up to the reorder point."""
    if daily_consumption <= 0:
        return 0
    target = reorder_point(daily_consumption, lead_time_days, safety_stock_days)
    return max(0, round(target - quantity_on_hand))
