"""Rule-based stockout/reorder math - no ML models, per the project guidelines ("this is
a Data Engineering project, not Data Science"). Everything here is a
textbook (s, S) inventory-policy formula: a trailing-window average
consumption rate, linearly extrapolated to "days until empty," and a
classic reorder-point calculation (lead-time demand + safety stock).
"""

from __future__ import annotations

CRITICAL_DAYS_THRESHOLD = 3
WARNING_DAYS_THRESHOLD = 7

DEFAULT_LEAD_TIME_DAYS = 7
DEFAULT_SAFETY_STOCK_DAYS = 3


def avg_daily_consumption(total_sold_quantity: float, lookback_days: int) -> float:
    """Average units sold per day over the trailing window.

    A simple trailing average, not a forecast model: easy to explain and
    good enough to drive a reorder threshold for a portfolio-scale system.
    """
    if lookback_days <= 0:
        return 0.0
    return max(total_sold_quantity, 0.0) / lookback_days


def effective_daily_demand(
    baseline_daily_demand: float | None, recent_total_sold: float, lookback_days: int
) -> tuple[float, str]:
    """Picks the demand rate reorder/stockout maths should use, and says which.

    Prefers the batch-computed historical baseline (demand_baseline table):
    a few hours of hot-tier sales are far too lumpy to extrapolate from for
    a wholesale catalogue. Falls back to the hot tier's own trailing average
    only for SKUs with no history (new products), so they're still covered.
    """
    if baseline_daily_demand is not None and baseline_daily_demand > 0:
        return float(baseline_daily_demand), "historical_baseline"
    return avg_daily_consumption(recent_total_sold, lookback_days), "hot_tier_recent_sales"


def days_until_stockout(quantity_on_hand: int, daily_consumption: float) -> float | None:
    """Linear extrapolation of current stock against the consumption rate.

    Returns None when there's no measurable consumption - "not at risk,"
    not "infinite days," since a flat depletion rate of zero says nothing
    about the future.
    """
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
    """Classic ROP = lead-time demand + safety stock."""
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
    """Sort key for ranking reorder urgency, most urgent first.

    days_until_stockout alone isn't enough: it floors quantity_on_hand at 0
    before dividing, so every already-oversold product ties at exactly 0.0
    regardless of how oversold it is (a -2 and a -640 product score the
    same). Breaking that tie by quantity_on_hand ascending puts the deepest
    deficits first instead of leaving "top N" to whatever order the DB
    query happened to return them in.
    """
    return (days_remaining if days_remaining is not None else float("inf"), quantity_on_hand)


def recommended_reorder_quantity(
    quantity_on_hand: int,
    daily_consumption: float,
    lead_time_days: int = DEFAULT_LEAD_TIME_DAYS,
    safety_stock_days: int = DEFAULT_SAFETY_STOCK_DAYS,
) -> int:
    """Units to order to bring stock back up to the reorder point.

    Brings stock up to exactly the reorder point rather than some larger
    target level: a minimal, easily-justified policy ("order enough to
    cover lead time + safety stock") rather than an arbitrary buffer.
    """
    if daily_consumption <= 0:
        return 0
    target = reorder_point(daily_consumption, lead_time_days, safety_stock_days)
    return max(0, round(target - quantity_on_hand))
