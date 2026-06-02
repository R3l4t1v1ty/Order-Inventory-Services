import json
import logging

from app.logging_config import JsonFormatter


def _record(msg, level=logging.INFO, extra=None):
    record = logging.LogRecord(
        name="inventory-service",
        level=level,
        pathname=__file__,
        lineno=1,
        msg=msg,
        args=(),
        exc_info=None,
    )
    for k, v in (extra or {}).items():
        setattr(record, k, v)
    return record


def test_format_produces_valid_json_with_core_fields():
    out = JsonFormatter().format(_record("order reserved"))
    parsed = json.loads(out)  # single valid JSON object (one line)
    assert parsed["level"] == "INFO"
    assert parsed["logger"] == "inventory-service"
    assert parsed["message"] == "order reserved"
    assert "timestamp" in parsed


def test_extra_fields_are_promoted_to_top_level():
    out = JsonFormatter().format(
        _record(
            "order reserved",
            extra={"order_id": "1", "correlation_id": "c1", "remaining": 5},
        )
    )
    parsed = json.loads(out)
    assert parsed["order_id"] == "1"
    assert parsed["correlation_id"] == "c1"
    assert parsed["remaining"] == 5


def test_output_is_single_line():
    out = JsonFormatter().format(_record("multi\nline?"))
    # The serialized record must be one physical line so log shippers can split
    # on newlines; embedded newlines in the message are escaped by json.dumps.
    assert "\n" not in out
