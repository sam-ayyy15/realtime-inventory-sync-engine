import copy
from datetime import datetime, timedelta, timezone

from fastavro.validation import validate as avro_validate

from validation import event_rules
from validation.idempotency import IdempotencyChecker
from validation.schema_registry import SchemaCompatibilityError, SchemaRegistry


def test_avro_schema_accepts_valid_event(inventory_delta_schema, valid_event):
    assert avro_validate(valid_event, inventory_delta_schema, raise_errors=False)


def test_avro_schema_rejects_missing_required_field(inventory_delta_schema, valid_event):
    bad_event = copy.deepcopy(valid_event)
    del bad_event["warehouse_id"]
    assert not avro_validate(bad_event, inventory_delta_schema, raise_errors=False)


def test_avro_schema_rejects_wrong_type(inventory_delta_schema, valid_event):
    bad_event = copy.deepcopy(valid_event)
    bad_event["delta_quantity"] = "not-an-int"
    assert not avro_validate(bad_event, inventory_delta_schema, raise_errors=False)


def test_schema_registry_registers_and_fetches(redis_client, inventory_delta_schema):
    registry = SchemaRegistry(redis_client)
    schema_id = registry.register_schema("test-subject", inventory_delta_schema)
    assert registry.get_schema(schema_id) == inventory_delta_schema
    assert registry.get_latest_schema("test-subject") == inventory_delta_schema


def test_schema_registry_allows_backward_compatible_field_addition(
    redis_client, inventory_delta_schema
):
    registry = SchemaRegistry(redis_client)
    registry.register_schema("test-subject", inventory_delta_schema)

    evolved = copy.deepcopy(inventory_delta_schema)
    evolved["fields"].append({"name": "batch_id", "type": ["null", "string"], "default": None})

    new_id = registry.register_schema("test-subject", evolved)
    assert registry.get_schema(new_id) == evolved


def test_schema_registry_rejects_field_removal(redis_client, inventory_delta_schema):
    registry = SchemaRegistry(redis_client)
    registry.register_schema("test-subject", inventory_delta_schema)

    broken = copy.deepcopy(inventory_delta_schema)
    broken["fields"] = [f for f in broken["fields"] if f["name"] != "warehouse_id"]

    try:
        registry.register_schema("test-subject", broken)
        assert False, "expected SchemaCompatibilityError"
    except SchemaCompatibilityError:
        pass


def test_schema_registry_rejects_new_field_without_default(redis_client, inventory_delta_schema):
    registry = SchemaRegistry(redis_client)
    registry.register_schema("test-subject", inventory_delta_schema)

    broken = copy.deepcopy(inventory_delta_schema)
    broken["fields"].append({"name": "no_default_field", "type": "string"})

    try:
        registry.register_schema("test-subject", broken)
        assert False, "expected SchemaCompatibilityError"
    except SchemaCompatibilityError:
        pass


def test_idempotency_checker_detects_duplicate(redis_client):
    checker = IdempotencyChecker(redis_client)
    assert checker.is_new("key-1") is True
    assert checker.is_new("key-1") is False
    assert checker.is_new("key-2") is True


RULES = event_rules.load_rules()


def _reasons(events: list[dict]) -> list[str]:
    return [reason for _, reason in event_rules.validate_batch(events, RULES).invalid_events]


def test_valid_event_passes(valid_event):
    result = event_rules.validate_batch([valid_event], RULES)
    assert result.valid_events == [valid_event]
    assert result.invalid_events == []


def test_rejects_null_required_field(valid_event):
    bad_event = copy.deepcopy(valid_event)
    bad_event["warehouse_id"] = None
    assert _reasons([valid_event, bad_event]) == ["missing_required_field"]


def test_rejects_unknown_event_type(valid_event):
    bad_event = copy.deepcopy(valid_event)
    bad_event["event_type"] = "transfer"
    assert _reasons([valid_event, bad_event]) == ["unknown_event_type"]


def test_rejects_zero_delta_quantity(valid_event):
    bad_event = copy.deepcopy(valid_event)
    bad_event["delta_quantity"] = 0
    assert _reasons([valid_event, bad_event]) == ["zero_quantity"]


def test_rejects_implausibly_large_quantity(valid_event):
    """The source data contains a real 80,995-unit entry error."""
    bad_event = copy.deepcopy(valid_event)
    bad_event["delta_quantity"] = -80995
    assert _reasons([valid_event, bad_event]) == ["quantity_out_of_range"]


def test_accepts_quantity_exactly_at_the_limit(valid_event):
    event = copy.deepcopy(valid_event)
    event["delta_quantity"] = RULES["delta_quantity"]["max"]
    assert _reasons([event]) == []


def test_rejects_unparseable_timestamp(valid_event):
    bad_event = copy.deepcopy(valid_event)
    bad_event["event_timestamp"] = "yesterday-ish"
    assert _reasons([bad_event]) == ["invalid_timestamp"]


def test_rejects_event_timestamp_too_far_in_the_future(valid_event):
    skewed_event = copy.deepcopy(valid_event)
    skewed_event["event_timestamp"] = (datetime.now(timezone.utc) + timedelta(hours=6)).isoformat()
    assert _reasons([valid_event, skewed_event]) == ["event_timestamp_too_far_in_future"]


def test_accepts_event_timestamp_within_skew_tolerance(valid_event):
    """Small clock drift between producers is allowed."""
    slightly_skewed = copy.deepcopy(valid_event)
    slightly_skewed["event_timestamp"] = (datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat()
    assert _reasons([slightly_skewed]) == []


def test_completeness_gate_trips_on_mostly_bad_batch(valid_event):
    bad_event = copy.deepcopy(valid_event)
    bad_event["warehouse_id"] = None

    result = event_rules.validate_batch([bad_event, bad_event, bad_event, valid_event], RULES)
    assert result.completeness_ratio == 0.25
    assert result.meets_completeness_gate is False
