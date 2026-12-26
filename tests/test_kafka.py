"""Loading events from Kafka: nothing lost and nothing counted twice, also when a run dies halfway.

The broker is the one that librdkafka (the C library under the Python client) can simulate in memory. Clients talk to
it over a real socket with the real protocol, so the test needs no Kafka installation.
"""

from datetime import date

import pytest
from confluent_kafka import Consumer, Producer

from pipeline.config import DLQ_TOPIC, EVENT_TOPIC
from pipeline.load_events import KafkaSource, load_events
from simulator import events
from tests.test_events import UNUSABLE, message

DAY = date(2026, 12, 1)


@pytest.fixture
def broker(warehouse, dwh, monkeypatch):
    cluster = Producer({"bootstrap.servers": "simulated", "test.mock.num.brokers": 1})
    node = next(iter(cluster.list_topics(timeout=10).brokers.values()))
    monkeypatch.setenv("KAFKA_BOOTSTRAP", f"{node.host}:{node.port}")
    monkeypatch.setenv("EVENT_TRANSPORT", "kafka")
    dwh.execute("truncate raw.app_events, ops.quarantine, ops.pipeline_runs, ops.alerts")
    yield f"{node.host}:{node.port}"


def last_run(dwh) -> tuple:
    return dwh.execute("select status, rows_read, rows_written, rows_rejected from ops.pipeline_runs"
                       " order by run_id desc limit 1").fetchone()


def test_valid_events_are_stored_and_the_rest_goes_to_the_dead_letter_topic(broker, dwh):
    sent = events.for_day(DAY)
    kinds = [m.kind for m in sent]
    assert min(map(kinds.count, ("valid", "duplicate", "malformed"))) > 0
    events.emit(DAY)

    load_events(DAY)

    assert last_run(dwh) == ("success", len(sent), kinds.count("valid"), kinds.count("malformed"))
    dead_letters = Consumer({"bootstrap.servers": broker, "group.id": "test", "auto.offset.reset": "earliest"})
    dead_letters.subscribe([DLQ_TOPIC])
    received = dead_letters.consume(kinds.count("malformed"), timeout=15)
    dead_letters.close()
    assert sorted(m.value() for m in received) == sorted(m.value for m in sent if m.kind == "malformed")
    assert all(dict(m.headers())["reason"] for m in received)


def test_no_message_can_block_the_ones_behind_it(broker, dwh):
    """If one made the load fail, it would be read again at every attempt and nothing after it would get through."""
    producer = Producer({"bootstrap.servers": broker})
    for value in [raw for raw, _ in UNUSABLE] + [message()]:
        producer.produce(EVENT_TOPIC, value=value)
    producer.flush(10)

    load_events(DAY)

    assert last_run(dwh) == ("success", len(UNUSABLE) + 1, 1, len(UNUSABLE))


def test_a_refused_dead_letter_raises_an_alert_and_the_day_is_still_loaded(broker, dwh, monkeypatch):
    class Refusing:
        def produce(self, topic, value, headers, on_delivery):
            on_delivery("message too large", None)

        def flush(self, timeout):
            return 0

    connect = KafkaSource.__init__

    def without_dead_letters(self, bootstrap):
        connect(self, bootstrap)
        self.dlq = Refusing()

    monkeypatch.setattr(KafkaSource, "__init__", without_dead_letters)
    events.emit(DAY)

    load_events(DAY)

    status, _, _, rejected = last_run(dwh)
    assert status == "success" and rejected > 0
    assert dwh.execute("select severity, source from ops.alerts").fetchall() == [("warn", "events")]


def test_a_run_that_was_killed_does_not_stay_running_forever(broker, dwh):
    dwh.execute("insert into ops.pipeline_runs (step, business_date, status) values ('events', %s, 'running')", (DAY,))
    load_events(DAY)
    assert dwh.execute("select status from ops.pipeline_runs order by run_id").fetchall() == [("failed",), ("success",)]


def test_the_next_run_continues_where_the_last_one_stopped(broker, dwh):
    events.emit(DAY)
    load_events(DAY)
    load_events(DAY)
    assert last_run(dwh)[:2] == ("success", 0)


def test_a_crash_before_the_offsets_are_committed_loses_and_doubles_nothing(broker, dwh, monkeypatch):
    sent = events.for_day(DAY)
    events.emit(DAY)

    def power_cut(self):
        raise ConnectionError("power cut")

    with monkeypatch.context() as patch:
        patch.setattr(KafkaSource, "commit", power_cut)
        with pytest.raises(ConnectionError):
            load_events(DAY)
    assert last_run(dwh)[0] == "failed"

    load_events(DAY)

    assert last_run(dwh)[:3] == ("success", len(sent), 0)  # everything was read again, and nothing was new
    stored = dwh.execute("select count(*) from raw.app_events").fetchone()[0]
    assert stored == sum(m.kind == "valid" for m in sent)


def test_no_events_yet_is_not_an_error(broker, dwh):
    load_events(DAY)
    assert last_run(dwh)[:2] == ("success", 0)
