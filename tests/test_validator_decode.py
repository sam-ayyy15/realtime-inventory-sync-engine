from validation.validator_service import _safe_decode_json, _safe_decode_key


def test_safe_decode_json_accepts_valid_object():
    assert _safe_decode_json(b'{"warehouse_id": "WH-001"}') == {"warehouse_id": "WH-001"}


def test_safe_decode_json_rejects_invalid_json_without_raising():
    assert _safe_decode_json(b"this is not json at all {{{") is None


def test_safe_decode_json_rejects_empty_bytes():
    assert _safe_decode_json(b"") is None


def test_safe_decode_json_rejects_non_utf8_bytes():
    assert _safe_decode_json(b"\xff\xfe\x00\x01") is None


def test_safe_decode_json_rejects_top_level_non_object():
    """Only JSON objects are valid events."""
    assert _safe_decode_json(b"[1, 2, 3]") is None
    assert _safe_decode_json(b'"just a string"') is None
    assert _safe_decode_json(b"42") is None


def test_safe_decode_key_handles_none():
    assert _safe_decode_key(None) is None


def test_safe_decode_key_decodes_valid_utf8():
    assert _safe_decode_key(b"WH-001") == "WH-001"


def test_safe_decode_key_rejects_invalid_utf8_without_raising():
    assert _safe_decode_key(b"\xff\xfe") is None
