"""Mobile app events for one day, including the problems real event streams have."""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta

import numpy as np

from pipeline.config import EVENT_TOPIC, event_file, settings
from simulator import reference as ref
from simulator import world

TRACKING_START = date(2026, 12, 1)  # the app started sending events on this day
FUNNEL = ("app_open", "view_product", "start_application", "submit_documents", "submit_application")
CONTINUE = (0.50, 0.25, 0.35, 0.30)  # chance that an ordinary visitor goes on to the next step
PAUSE = (45, 90, 240, 180)  # average seconds before the next step
VISITORS_PER_DAY = 6000


@dataclass(frozen=True)
class Message:
    key: str
    value: bytes
    kind: str  # valid, duplicate or malformed: the answer key for tests, never sent


def for_day(day: date) -> list[Message]:
    """The messages that arrive on `day`: its own events, plus stragglers from the day before."""
    if day < TRACKING_START:
        return []
    cfg = settings()
    events = [e for e, late in _happened_on(day, cfg.sim_seed, cfg.sim_scale) if not late]
    if day > TRACKING_START:
        events += [e for e, late in _happened_on(day - timedelta(days=1), cfg.sim_seed, cfg.sim_scale) if late]
    events.sort(key=lambda e: e["event_time"])

    rng = np.random.default_rng([cfg.sim_seed, 7, day.toordinal()])
    messages = []
    for event in events:
        valid = Message(event["device_id"], _encode(event), "valid")
        messages.append(valid)
        roll = rng.random()
        if roll < 0.010:  # the app retried because it missed the acknowledgement
            messages.append(Message(valid.key, valid.value, "duplicate"))
        elif roll < 0.014:
            messages.append(Message(valid.key, _corrupt(event, int(rng.integers(5))), "malformed"))
    return messages


def emit(day: date) -> int:
    """Send a day's messages to Kafka, or to a file when there is no broker."""
    messages = for_day(day)
    cfg = settings()
    if cfg.event_transport == "file":
        path = event_file(day)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"".join(m.value + b"\n" for m in messages))
        return len(messages)

    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": cfg.kafka_bootstrap, "enable.idempotence": True, "linger.ms": 20})
    failures = []
    for m in messages:
        # The device is the key, so one device's events stay in order within a partition.
        producer.produce(EVENT_TOPIC, key=m.key, value=m.value,
                         on_delivery=lambda err, _: failures.append(err) if err else None)
        producer.poll(0)
    undelivered = producer.flush(30)
    if failures or undelivered:
        raise RuntimeError(f"{len(failures) + undelivered} events were not delivered: {failures[:1]}")
    return len(messages)


def _happened_on(day: date, seed: int, scale: float) -> list[tuple[dict, bool]]:
    """Every event of the visits that began on `day`, with a flag for those that arrive the next day."""
    rng = np.random.default_rng([seed, 6, day.toordinal()])
    contracts = world.build(seed, scale).contracts
    applied = contracts[contracts.applied_at.dt.date == day]
    journeys = [
        # Applications that became a contract go through the whole funnel.
        (c.applied_at.to_pydatetime(), _digest("customer", c.customer_id), c.application_id, c.product_code,
         int(c.principal), len(FUNNEL), "application_approved")
        for c in applied.itertuples()
    ]
    for i in range(rng.poisson(VISITORS_PER_DAY * scale)):
        steps = 1
        while steps < len(FUNNEL) and rng.random() < CONTINUE[steps - 1]:
            steps += 1
        start = datetime(day.year, day.month, day.day) + timedelta(seconds=6 * 3600 + rng.beta(3, 2) * 17 * 3600)
        visitor = _digest("visitor", int(rng.integers(max(50, int(20_000 * scale)))))
        product = ref.PRODUCTS[rng.choice(len(ref.PRODUCTS), p=[p[7] for p in ref.PRODUCTS])][0]
        amount = int(max(1, rng.lognormal(2.3, 0.6))) * 1_000_000
        journeys.append((start, visitor, f"APP-{_digest(day, i)[:10]}", product, amount, steps, "application_rejected"))

    events = []
    for start, device, application, product, amount, steps, decision in journeys:
        platform = ("android", "android", "android", "android", "android", "ios", "ios", "ios", "web")[
            int(device[:6], 16) % 9]
        at = start
        for step, name in enumerate(FUNNEL[:steps] + ((decision,) if steps == len(FUNNEL) else ())):
            if step:
                at += timedelta(seconds=rng.exponential(PAUSE[min(step - 1, 3)]) + 2)
                if rng.random() < 0.04:  # put the phone away and come back later: a new session
                    at += timedelta(minutes=float(rng.uniform(35, 120)))
            properties = {} if step == 0 else {"product_code": product}
            if step >= 2:
                properties["requested_amount"] = amount
            event = {
                "event_id": str(uuid.UUID(bytes=rng.bytes(16), version=4)),
                "event_type": name,
                "event_time": at.isoformat(timespec="seconds") + "+07:00",
                "device_id": device,
                "platform": platform,
                "application_id": application if step >= 2 else None,
                "properties": properties,
            }
            events.append((event, rng.random() < 0.01 or at.date() > day))
    return events


def _corrupt(event: dict, how: int) -> bytes:
    broken = dict(event, event_id=str(uuid.uuid5(uuid.NAMESPACE_URL, event["event_id"])))
    if how == 0:
        return _encode(broken)[:-25]  # cut off in transit
    if how == 1:
        del broken["event_id"]
    elif how == 2:
        broken["event_type"] = "debug_ping"
    elif how == 3:
        broken["event_time"] = "2099-01-01T00:00:00+07:00"  # wrong clock on the device
    else:
        broken["device_id"] = None
    return _encode(broken)


def _encode(event: dict) -> bytes:
    return json.dumps(event, ensure_ascii=False).encode()


def _digest(*parts) -> str:
    return hashlib.md5("|".join(map(str, parts)).encode(), usedforsecurity=False).hexdigest()[:16]
