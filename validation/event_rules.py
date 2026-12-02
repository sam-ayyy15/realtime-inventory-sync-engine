"""Business rules an inventory event must pass before it can change stock.

Thresholds are configured in validation_rules.yml.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml

RULES_PATH = Path(__file__).parent / "validation_rules.yml"


def load_rules(path: Path = RULES_PATH) -> dict:
    return yaml.safe_load(path.read_text())


def _parse_timestamp(raw: Any) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(raw)
    except (TypeError, ValueError):
        return None
    # Producers send UTC; treat a missing timezone as UTC.
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def check_event(event: dict[str, Any], rules: dict, now: datetime) -> str | None:
    """Returns the DLQ reason for the first rule the event fails, or None."""
    for name in rules["required_fields"]:
        if event.get(name) is None:
            return "missing_required_field"

    if event["event_type"] not in rules["allowed_event_types"]:
        return "unknown_event_type"

    quantity = event["delta_quantity"]
    limits = rules["delta_quantity"]
    if quantity == 0 and limits.get("nonzero"):
        return "zero_quantity"
    if not limits["min"] <= quantity <= limits["max"]:
        return "quantity_out_of_range"

    event_time = _parse_timestamp(event["event_timestamp"])
    if event_time is None:
        return "invalid_timestamp"
    # A far-future timestamp would advance Spark's watermark and make it
    # drop later events as late.
    if event_time - now > timedelta(minutes=rules["max_future_skew_minutes"]):
        return "event_timestamp_too_far_in_future"

    return None


@dataclass
class BatchValidationResult:
    valid_events: list[dict] = field(default_factory=list)
    invalid_events: list[tuple[dict, str]] = field(default_factory=list)
    completeness_ratio: float = 1.0
    meets_completeness_gate: bool = True


def validate_batch(events: list[dict[str, Any]], rules: dict, now: datetime | None = None) -> BatchValidationResult:
    """Splits a batch into valid events and (event, reason) rejects.

    Also reports the share of valid events. A low ratio is logged as a
    warning (it usually points to a broken producer) but doesn't block the
    valid events.
    """
    now = now or datetime.now(timezone.utc)
    result = BatchValidationResult()
    for event in events:
        reason = check_event(event, rules, now)
        if reason is None:
            result.valid_events.append(event)
        else:
            result.invalid_events.append((event, reason))

    if events:
        result.completeness_ratio = len(result.valid_events) / len(events)
    result.meets_completeness_gate = result.completeness_ratio >= rules["min_completeness_ratio"]
    return result
