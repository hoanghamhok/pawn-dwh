"""The Spark job that groups events into visits. Needs Java, like the job itself."""

import os
import shutil
from datetime import date, datetime, timedelta, timezone

import pyarrow as pa
import pytest

from pipeline.lake import SCHEMA, partition_files, write_partition
from pipeline.sessionize import JDBC_JAR, read_events, sessionize, spark_session

VIETNAM = timezone(timedelta(hours=7))


@pytest.fixture(scope="module")
def spark():
    has_java = shutil.which("java") or os.environ.get("JAVA_HOME")
    if not os.environ.get("CI") and not (has_java and JDBC_JAR.exists()):
        pytest.skip("needs Java and the JDBC driver (scripts/get_jdbc_driver.sh)")
    session = spark_session()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def visits(spark, *events) -> list:
    """`events` are (event_id, device, time, type, application, product)."""
    rows = [{"event_id": i, "device_id": device, "event_time": datetime.fromisoformat(at).replace(tzinfo=VIETNAM),
             "event_type": kind, "platform": "ios", "application_id": application, "product_code": product}
            for i, device, at, kind, application, product in events]
    table = pa.Table.from_pylist(rows, SCHEMA)
    return sessionize(spark.createDataFrame(table)).orderBy("device_id", "started_at").collect()


def test_a_visit_ends_after_thirty_quiet_minutes(spark):
    found = visits(
        spark,
        ("1", "a", "2026-12-01 09:00:00", "app_open", None, None),
        ("2", "a", "2026-12-01 09:30:00", "view_product", None, "CAR"),  # exactly 30 minutes: same visit
        ("3", "a", "2026-12-01 10:00:01", "app_open", None, None),  # one second more: a new visit
        ("4", "b", "2026-12-01 09:10:00", "app_open", None, None),  # somebody else
    )
    assert [(v.device_id, v.event_count, v.duration_seconds, v.furthest_step) for v in found] == [
        ("a", 2, 1800, 2), ("a", 1, 0, 1), ("b", 1, 0, 1)]
    assert len({v.session_id for v in found}) == 3


def test_a_visit_belongs_to_the_day_it_started_in_vietnam(spark):
    [visit] = visits(
        spark,
        ("1", "a", "2026-12-01 23:50:00", "app_open", None, None),
        ("2", "a", "2026-12-02 00:05:00", "view_product", None, "CAR"),
    )
    assert str(visit.session_date) == "2026-12-01"


def test_a_visit_keeps_the_last_application_and_the_furthest_step(spark):
    [visit] = visits(
        spark,
        ("1", "a", "2026-12-01 09:00:00", "start_application", "APP-1", "CAR"),
        ("2", "a", "2026-12-01 09:05:00", "submit_documents", "APP-1", "CAR"),
        ("3", "a", "2026-12-01 09:10:00", "start_application", "APP-2", "GOLD"),
        ("4", "a", "2026-12-01 09:11:00", "app_open", None, None),
    )
    assert (visit.application_id, visit.product_code, visit.furthest_step) == ("APP-2", "GOLD", 4)


def test_events_are_read_the_same_way_from_a_folder_and_from_s3(spark, lake):
    at = datetime(2026, 12, 1, 23, 50, tzinfo=VIETNAM)
    row = {"event_id": "1", "event_type": "app_open", "event_time": at, "device_id": "a", "platform": "ios",
           "application_id": None, "product_code": None, "requested_amount": None}
    write_partition("app_events", date(2026, 12, 1), pa.Table.from_pylist([row], SCHEMA))
    later = row | {"event_id": "2", "event_time": at + timedelta(minutes=15)}
    write_partition("app_events", date(2026, 12, 2), pa.Table.from_pylist([later], SCHEMA))

    files = partition_files("app_events", date(2026, 11, 30), date(2026, 12, 2))
    [visit] = sessionize(read_events(spark, files)).collect()

    assert (visit.event_count, visit.duration_seconds, str(visit.session_date)) == (2, 900, "2026-12-01")
