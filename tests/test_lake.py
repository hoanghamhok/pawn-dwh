"""The data lake writes to a local folder and to S3 with the same code."""

import os
from datetime import UTC, date, datetime

import pyarrow as pa
import pyarrow.parquet as pq

from pipeline.lake import SCHEMA, open_lake, partition_files, write_partition


def table(n: int) -> pa.Table:
    row = {"event_id": "e", "event_type": "app_open", "event_time": datetime(2026, 12, 1, tzinfo=UTC),
           "device_id": "d", "platform": "ios", "application_id": None, "product_code": None, "requested_amount": None}
    return pa.Table.from_pylist([row | {"event_id": str(i)} for i in range(n)], SCHEMA)


def test_writing_a_day_again_replaces_it(lake):
    write_partition("app_events", date(2026, 12, 1), table(5))
    write_partition("app_events", date(2026, 12, 1), table(3))
    write_partition("app_events", date(2026, 12, 2), table(4))

    files = partition_files("app_events", date(2026, 12, 1), date(2026, 12, 2))

    filesystem, _ = open_lake()
    assert [pq.read_table(f, filesystem=filesystem, partitioning=None).num_rows for f in files] == [3, 4]


def test_only_the_days_asked_for_are_listed(lake):
    for day in (1, 2, 3):
        write_partition("app_events", date(2026, 12, day), table(1))
    files = partition_files("app_events", date(2026, 12, 2), date(2026, 12, 9))
    assert [os.path.basename(os.path.dirname(f)) for f in files] == ["dt=2026-12-02", "dt=2026-12-03"]
