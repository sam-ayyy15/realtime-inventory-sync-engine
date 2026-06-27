import copy
from datetime import datetime, timedelta, timezone

from fastavro.validation import validate as avro_validate

from validation.expectations import InventoryEventValidator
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


def test_great_expectations_catches_null_required_field(valid_event):
    validator = InventoryEventValidator()
    bad_event = copy.deepcopy(valid_event)
    bad_event["warehouse_id"] = None

    result = validator.validate_batch([valid_event, bad_event])
    assert len(result.valid_events) == 1
    assert len(result.invalid_events) == 1


def test_great_expectations_catches_invalid_event_type(valid_event):
    validator = InventoryEventValidator()
    bad_event = copy.deepcopy(valid_event)
    bad_event["event_type"] = "not_a_real_type"

    result = validator.validate_batch([valid_event, bad_event])
    assert len(result.valid_events) == 1
    assert len(result.invalid_events) == 1


def test_great_expectations_catches_zero_delta_quantity(valid_event):
    validator = InventoryEventValidator()
    bad_event = copy.deepcopy(valid_event)
    bad_event["delta_quantity"] = 0

    result = validator.validate_batch([valid_event, bad_event])
    assert len(result.valid_events) == 1
    assert len(result.invalid_events) == 1


def test_rejects_event_timestamp_too_far_in_the_future(valid_event):
    """Regression test: Spark's watermark advances off the max event_ts it
    has ever seen, with no per-key isolation, so a single clock-skewed
    event silently poisoned window-based anomaly detection for every
    warehouse/product until real time caught up to the bogus watermark -
    found via adversarial testing (docs/TROUBLESHOOTING.md, scenario 10).
    Rejecting implausible future timestamps here keeps them out of Spark
    entirely.
    """
    validator = InventoryEventValidator()
    skewed_event = copy.deepcopy(valid_event)
    skewed_event["event_timestamp"] = (
        datetime.now(timezone.utc) + timedelta(hours=6)
    ).isoformat()

    result = validator.validate_batch([valid_event, skewed_event])
    assert len(result.valid_events) == 1
    assert len(result.invalid_events) == 1
    assert result.invalid_events[0][1] == "event_timestamp_too_far_in_future"


def test_accepts_event_timestamp_within_skew_tolerance(valid_event):
    """A few seconds/minutes of real-world clock drift between producers
    must not be rejected - only implausible skew should be."""
    validator = InventoryEventValidator()
    slightly_skewed = copy.deepcopy(valid_event)
    slightly_skewed["event_timestamp"] = (
        datetime.now(timezone.utc) + timedelta(minutes=1)
    ).isoformat()

    result = validator.validate_batch([slightly_skewed])
    assert len(result.valid_events) == 1
    assert len(result.invalid_events) == 0


def test_great_expectations_completeness_gate_trips_on_mostly_bad_batch(valid_event):
    validator = InventoryEventValidator()
    bad_event = copy.deepcopy(valid_event)
    bad_event["warehouse_id"] = None

    result = validator.validate_batch([bad_event, bad_event, bad_event, valid_event])
    assert result.completeness_ratio == 0.25
    assert result.meets_completeness_gate is False
