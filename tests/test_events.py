"""Validation of app events, one message at a time."""

import json
from datetime import datetime, timedelta, timezone

import pytest

from pipeline.event_rules import parse
from pipeline.load_events import validate

NOW = datetime(2026, 12, 2, tzinfo=timezone(timedelta(hours=7)))
GOOD = {
    "event_id": "0b7e2f64-3c1e-4e55-9a3b-3f0c5c1c7f10",
    "event_type": "view_product",
    "event_time": "2026-12-01T09:15:00+07:00",
    "device_id": "a1b2",
    "platform": "ios",
    "application_id": None,
    "properties": {"product_code": "CAR"},
}


def message(**changes) -> bytes:
    return json.dumps(GOOD | changes).encode()


UNUSABLE = [
    (message()[:-10], "invalid JSON"),
    (b"", "invalid JSON"),  # Kafka allows messages without content
    (b"\x00\x00\x00\x01", "invalid JSON"),
    (b"\xff\xfe", "invalid JSON"),
    (b"[" * 100_000, "invalid JSON"),
    (message(properties={"speed": float("nan")}), "invalid JSON"),
    (message(device_id="\ud83d"), "invalid JSON"),  # the first half of an emoji
    (message(device_id="a\x00b"), "null character"),
    (message(properties={"note": "\x00"}), "null character"),
    (b"[1, 2]", "not a JSON object"),
    (message(event_id=None), "missing or invalid event_id"),
    (message(event_id="42"), "missing or invalid event_id"),
    (message(event_type="debug_ping"), "unknown event_type"),
    (message(event_type=["app_open"]), "unknown event_type"),
    (message(device_id=""), "missing or invalid device_id"),
    (message(device_id="x" * 3000), "missing or invalid device_id"),
    (message(platform="windows"), "unknown platform"),
    (message(platform={"os": "ios"}), "unknown platform"),
    (message(application_id={"id": 1}), "invalid application_id"),
    (message(event_time="yesterday"), "missing or invalid event_time"),
    (message(event_time="2026-12-01T09:15:00"), "missing or invalid event_time"),  # no time zone
    (message(event_time="2099-01-01T00:00:00+07:00"), "event_time in the future"),
    (message(event_time="1970-01-01T07:00:00+07:00"), "event_time too old"),  # a device that lost its clock
    (message(event_time="0001-01-01T00:00:00+07:00"), "event_time too old"),
    (message(properties="CAR"), "invalid properties"),
    (message(properties={"product_code": ["CAR"]}), "invalid product_code"),
    (message(properties={"requested_amount": "ten million"}), "invalid requested_amount"),
    (message(properties={"requested_amount": 1.5}), "invalid requested_amount"),
    (message(properties={"requested_amount": 10**30}), "invalid requested_amount"),
]


def test_a_good_event_becomes_a_row():
    row = parse(message(), NOW)
    assert row["event_time"] == datetime.fromisoformat("2026-12-01T09:15:00+07:00")
    assert json.loads(row["properties"]) == {"product_code": "CAR"}


@pytest.mark.parametrize(("raw", "reason"), UNUSABLE)
def test_a_bad_event_is_rejected_with_a_reason(raw, reason):
    with pytest.raises(ValueError, match=reason):
        parse(raw, NOW)


def test_one_bad_message_does_not_stop_the_others():
    events, rejects = validate([("0/1", message()), ("0/2", b"{"), ("0/3", message())], NOW)
    assert [e["_source_ref"] for e in events] == ["0/1"]  # 0/3 repeats the event_id of 0/1
    assert rejects == [("0/2", "invalid JSON", b"{")]
