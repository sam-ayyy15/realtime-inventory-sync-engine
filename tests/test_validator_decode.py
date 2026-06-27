from validation.validator_service import _safe_decode_json, _safe_decode_key


def test_safe_decode_json_accepts_valid_object():
    assert _safe_decode_json(b'{"warehouse_id": "WH-001"}') == {"warehouse_id": "WH-001"}


def test_safe_decode_json_rejects_invalid_json_without_raising():
    """Regression test: kafka-python's own deserializer callback used to
    do this json.loads() call, and an exception there crashes the
    consumer's internal fetch loop - not catchable from our message loop,
    and the bad offset never gets marked consumed, so the same poison-pill
    message crashes the validator again on every restart. Decoding here
    instead means a bad message can be routed to the DLQ and skipped.
    """
    assert _safe_decode_json(b"this is not json at all {{{") is None


def test_safe_decode_json_rejects_empty_bytes():
    assert _safe_decode_json(b"") is None


def test_safe_decode_json_rejects_non_utf8_bytes():
    assert _safe_decode_json(b"\xff\xfe\x00\x01") is None


def test_safe_decode_json_rejects_top_level_non_object():
    """A valid JSON array or scalar at the top level isn't a usable event -
    it has no .get()/[] access for "warehouse_id" etc downstream."""
    assert _safe_decode_json(b"[1, 2, 3]") is None
    assert _safe_decode_json(b'"just a string"') is None
    assert _safe_decode_json(b"42") is None


def test_safe_decode_key_handles_none():
    assert _safe_decode_key(None) is None


def test_safe_decode_key_decodes_valid_utf8():
    assert _safe_decode_key(b"WH-001") == "WH-001"


def test_safe_decode_key_rejects_invalid_utf8_without_raising():
    assert _safe_decode_key(b"\xff\xfe") is None
