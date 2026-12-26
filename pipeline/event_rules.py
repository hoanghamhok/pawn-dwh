"""What a usable app event looks like. Only the standard library, so the Databricks job applies the same rules."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta

# Tuples, because looking for a list or an object in a set is an error instead of False.
EVENT_TYPES = ("app_open", "view_product", "start_application", "submit_documents", "submit_application",
               "application_approved", "application_rejected")
PLATFORMS = ("android", "ios", "web")
MAX_AGE = timedelta(days=30)  # must outlast any outage; anything older comes from a device with a wrong clock
MAX_AMOUNT = 10**12


def parse(raw: bytes, now: datetime) -> dict:
    """Turn a message into a row for raw.app_events, or raise ValueError with the reason it is unusable.

    Whatever a later step cannot handle has to be caught here. A message that made the load fail would be read again
    at every attempt, and none of the events behind it would ever get through.
    """
    try:
        event = json.loads(raw)
        text = json.dumps(event, ensure_ascii=False, allow_nan=False)  # Python reads NaN, although it is not JSON
        text.encode()  # fails on half an emoji
    except (ValueError, RecursionError):
        raise ValueError("invalid JSON") from None
    if "\\u0000" in text:
        raise ValueError("null character")  # PostgreSQL cannot store it
    if not isinstance(event, dict):
        raise ValueError("not a JSON object")
    try:
        event_id = str(uuid.UUID(event["event_id"]))
    except (KeyError, ValueError, TypeError, AttributeError):
        raise ValueError("missing or invalid event_id") from None
    if event.get("event_type") not in EVENT_TYPES:
        raise ValueError("unknown event_type")
    if not _is_name(event.get("device_id")):
        raise ValueError("missing or invalid device_id")
    if event.get("platform") not in PLATFORMS:
        raise ValueError("unknown platform")
    application_id = event.get("application_id")
    if application_id is not None and not _is_name(application_id):
        raise ValueError("invalid application_id")
    try:
        event_time = datetime.fromisoformat(event["event_time"])
        age = now - event_time
    except (KeyError, ValueError, TypeError):  # TypeError: no time zone, so it cannot be compared
        raise ValueError("missing or invalid event_time") from None
    if age < -timedelta(minutes=5):
        raise ValueError("event_time in the future")
    if age > MAX_AGE:
        raise ValueError("event_time too old")
    properties = event.get("properties") or {}
    if not isinstance(properties, dict):
        raise ValueError("invalid properties")
    product, amount = properties.get("product_code"), properties.get("requested_amount")
    if product is not None and not _is_name(product):
        raise ValueError("invalid product_code")
    if amount is not None and not (type(amount) is int and 0 < amount <= MAX_AMOUNT):
        raise ValueError("invalid requested_amount")
    return {
        "event_id": event_id,
        "event_type": event["event_type"],
        "event_time": event_time,
        "device_id": event["device_id"],
        "platform": event["platform"],
        "application_id": application_id,
        "properties": json.dumps(properties, ensure_ascii=False),
    }


def _is_name(value: object) -> bool:
    return isinstance(value, str) and 0 < len(value) <= 64
