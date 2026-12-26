"""Load mobile app events from Kafka into raw.

Offsets are committed only after the rows are in the database, so a crash can lead to messages being read twice
but never to messages being lost. Reading twice is harmless because event_id is the primary key.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import closing
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import pandas as pd

from pipeline import ops
from pipeline.config import DLQ_TOPIC, EVENT_TOPIC, TIMEZONE, event_file, settings
from pipeline.db import connect, upsert_frame
from pipeline.event_rules import parse

CONSUMER_GROUP = "dwh-raw-loader"
BATCH_SIZE = 5000

Record = tuple[str, bytes]  # where the message came from, and its content
Reject = tuple[str, str, bytes]  # the same, with the reason in between


def load_events(day: date) -> None:
    cfg = settings()
    source = KafkaSource(cfg.kafka_bootstrap) if cfg.event_transport == "kafka" else FileSource(day)
    now = datetime.combine(day + timedelta(days=1), time.min, ZoneInfo(TIMEZONE))  # the run happens after midnight
    with (ops.step("events", day) as result, closing(source),
          connect(cfg.dwh_dsn, autocommit=True) as conn):
        for batch in source.batches():
            events, rejects = validate(batch, now)
            with conn.transaction():
                frame = pd.DataFrame(events).assign(_batch_date=day)
                written = upsert_frame(conn, frame, "raw.app_events", ["event_id"], update=False)
                ops.quarantine(conn, "app_events", day, rejects)
            if lost := source.reject(rejects):
                ops.alert("warn", "events", f"{lost} unusable messages did not reach {DLQ_TOPIC}. They are in"
                                            " ops.quarantine.", day)
            source.commit()
            result.read += len(batch)
            result.written += written
            result.rejected += len(rejects)
        conn.execute("analyze raw.app_events")
        result.message = f"{result.read - result.written - result.rejected} duplicates ignored"


def validate(batch: list[Record], now: datetime) -> tuple[list[dict], list[Reject]]:
    events, rejects = {}, []
    for ref, raw in batch:
        try:
            event = parse(raw, now)
            events.setdefault(event["event_id"], event | {"_source_ref": ref})
        except ValueError as error:
            rejects.append((ref, str(error), raw))
    return list(events.values()), rejects


class KafkaSource:
    """Reads from the last committed offset up to where the topic ended when the run started."""

    def __init__(self, bootstrap: str, topic: str = EVENT_TOPIC):
        from confluent_kafka import Consumer, Producer

        self.topic = topic
        self.position: dict[int, int] = {}
        self.dlq = Producer({"bootstrap.servers": bootstrap, "message.max.bytes": 2_000_000})  # the broker decides
        self.consumer = Consumer({
            "bootstrap.servers": bootstrap,
            "group.id": CONSUMER_GROUP,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        })

    def batches(self) -> Iterator[list[Record]]:
        from confluent_kafka import KafkaError, KafkaException, TopicPartition

        metadata = self.consumer.list_topics(self.topic, timeout=15).topics[self.topic]
        if metadata.error:
            if metadata.error.code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                return  # nobody has sent an event yet
            raise KafkaException(metadata.error)
        partitions = [TopicPartition(self.topic, p) for p in metadata.partitions]
        end = {}
        for tp in self.consumer.committed(partitions, timeout=15):
            low, high = self.consumer.get_watermark_offsets(TopicPartition(self.topic, tp.partition), timeout=15)
            self.position[tp.partition] = max(tp.offset, low)  # no commit yet is a negative offset
            end[tp.partition] = high
        self.consumer.assign([TopicPartition(self.topic, p, offset) for p, offset in self.position.items()])

        # Ask for no more than there is, because consume() waits for the full number or the timeout.
        while (remaining := sum(end[p] - self.position[p] for p in end)) > 0:
            messages = self.consumer.consume(min(remaining, BATCH_SIZE), timeout=10)
            if not messages:
                raise TimeoutError(f"no messages from {self.topic} although more were expected")
            batch = []
            for m in messages:
                if m.error():
                    raise KafkaException(m.error())
                self.position[m.partition()] = m.offset() + 1
                batch.append((f"{self.topic}/{m.partition()}/{m.offset()}", m.value() or b""))
            yield batch

    def reject(self, rejects: list[Reject]) -> int:
        """Copy unusable messages to the dead letter topic, where the team that sent them can look at them.

        Returns how many did not get there. That is no reason to stop, because ops.quarantine has them too.
        """
        refused = []
        for ref, reason, raw in rejects:
            self.dlq.produce(DLQ_TOPIC, value=raw, headers={"reason": reason, "source": ref},
                             on_delivery=lambda error, _: refused.append(error) if error else None)
        return self.dlq.flush(15) + len(refused)

    def commit(self) -> None:
        from confluent_kafka import TopicPartition

        self.consumer.commit(offsets=[TopicPartition(self.topic, p, o) for p, o in self.position.items()],
                             asynchronous=False)

    def close(self) -> None:
        self.consumer.close()


class FileSource:
    """Stands in for Kafka when there is no broker: one JSON Lines file per day."""

    def __init__(self, day: date):
        self.path = event_file(day)

    def batches(self) -> Iterator[list[Record]]:
        lines = self.path.read_bytes().splitlines() if self.path.exists() else []
        for i in range(0, len(lines), BATCH_SIZE):
            yield [(f"{self.path.parent.name}/{i + n}", line) for n, line in enumerate(lines[i : i + BATCH_SIZE])]

    def reject(self, rejects: list[Reject]) -> int:
        return 0  # they are in ops.quarantine

    def commit(self) -> None:
        pass

    def close(self) -> None:
        pass
