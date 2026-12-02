import pytest

from api import rules


def test_avg_daily_consumption_basic():
    assert rules.avg_daily_consumption(70.0, 7) == 10.0


def test_avg_daily_consumption_zero_lookback():
    assert rules.avg_daily_consumption(70.0, 0) == 0.0


def test_avg_daily_consumption_negative_sold_clamped_to_zero():
    assert rules.avg_daily_consumption(-5.0, 7) == 0.0


def test_days_until_stockout_normal():
    assert rules.days_until_stockout(100, 10.0) == 10.0


def test_days_until_stockout_no_consumption_is_not_at_risk():
    assert rules.days_until_stockout(100, 0.0) is None


def test_days_until_stockout_negative_quantity_clamped():
    assert rules.days_until_stockout(-5, 10.0) == 0.0


def test_stockout_risk_level_thresholds():
    assert rules.stockout_risk_level(None) == "not_at_risk"
    assert rules.stockout_risk_level(1.0) == "critical"
    assert rules.stockout_risk_level(5.0) == "warning"
    assert rules.stockout_risk_level(30.0) == "ok"


def test_reorder_point_formula():
    assert rules.reorder_point(daily_consumption=10.0, lead_time_days=7, safety_stock_days=3) == 100.0


def test_needs_reorder_true_when_at_or_below_reorder_point():
    assert rules.needs_reorder(quantity_on_hand=100, daily_consumption=10.0, lead_time_days=7, safety_stock_days=3)
    assert rules.needs_reorder(quantity_on_hand=50, daily_consumption=10.0, lead_time_days=7, safety_stock_days=3)


def test_needs_reorder_false_when_well_stocked():
    assert not rules.needs_reorder(
        quantity_on_hand=500, daily_consumption=10.0, lead_time_days=7, safety_stock_days=3
    )


def test_needs_reorder_false_when_no_consumption():
    assert not rules.needs_reorder(quantity_on_hand=0, daily_consumption=0.0)


def test_recommended_reorder_quantity_brings_stock_to_reorder_point():
    qty = rules.recommended_reorder_quantity(
        quantity_on_hand=20, daily_consumption=10.0, lead_time_days=7, safety_stock_days=3
    )
    assert qty == 80  # reorder_point(100) - 20


def test_recommended_reorder_quantity_never_negative():
    qty = rules.recommended_reorder_quantity(
        quantity_on_hand=500, daily_consumption=10.0, lead_time_days=7, safety_stock_days=3
    )
    assert qty == 0


def test_reorder_priority_breaks_ties_among_already_oversold_products():
    """Regression test: days_until_stockout floors quantity_on_hand at 0
    before dividing, so every already-oversold product ties at exactly 0.0
    under that key alone - found while reviewing /reorder-recommendations
    output where the "top 10" turned out to be an arbitrary subset of 170
    oversold products, not the 10 most urgent. The deepest deficit (most
    negative quantity_on_hand) must sort first among ties.
    """
    keys = [rules.reorder_priority(0.0, -2), rules.reorder_priority(0.0, -640), rules.reorder_priority(0.0, -10)]
    assert sorted(keys) == [
        rules.reorder_priority(0.0, -640),
        rules.reorder_priority(0.0, -10),
        rules.reorder_priority(0.0, -2),
    ]


def test_reorder_priority_orders_by_days_remaining_first():
    assert rules.reorder_priority(1.0, -1000) < rules.reorder_priority(2.0, 0)


def test_reorder_priority_not_at_risk_sorts_last():
    assert rules.reorder_priority(5.0, -1000) < rules.reorder_priority(None, -1000)


def test_effective_daily_demand_prefers_historical_baseline():
    """A wholesale order of 48 units on the one replayed day must not be
    read as "48 units/day" when 28 days of history say ~1.7/day."""
    rate, source = rules.effective_daily_demand(1.7, recent_total_sold=48, lookback_days=7)
    assert rate == 1.7
    assert source == "historical_baseline"


@pytest.mark.parametrize("baseline", [None, 0.0])
def test_effective_daily_demand_falls_back_to_hot_tier_for_new_products(baseline):
    rate, source = rules.effective_daily_demand(baseline, recent_total_sold=14, lookback_days=7)
    assert rate == 2.0
    assert source == "hot_tier_recent_sales"
