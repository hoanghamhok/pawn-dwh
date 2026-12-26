"""Copy app events to the data lake as Parquet files, one folder per event date.

The lake is a local folder by default. With LAKE_URI=s3://bucket/prefix the same code writes to Amazon S3.
"""

from __future__ import annotations

from datetime import date, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow import fs

from pipeline import ops
from pipeline.config import ROOT, settings
from pipeline.db import connect, query_frame

SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("event_type", pa.string()),
    ("event_time", pa.timestamp("us", tz="UTC")),
    ("device_id", pa.string()),
    ("platform", pa.string()),
    ("application_id", pa.string()),
    ("product_code", pa.string()),
    ("requested_amount", pa.int64()),
])


def export_events(day: date) -> None:
    """Rewrite the partition of every event date that received events in this batch.

    Late events belong to an earlier date, so more than one partition can change. Each is rewritten in full, which
    keeps a rerun from duplicating rows.
    """
    with ops.step("lake", day) as result, connect(settings().dwh_dsn) as conn:
        dates = [r[0] for r in conn.execute(
            "select distinct event_time::date from raw.app_events where _batch_date = %s order by 1", (day,))]
        for event_date in dates:
            frame = query_frame(
                conn,
                "select event_id::text, event_type, event_time, device_id, platform, application_id,"
                " properties->>'product_code' as product_code,"
                " (properties->>'requested_amount')::bigint as requested_amount"
                " from raw.app_events where event_time >= %s::date and event_time < %s::date order by event_time",
                (event_date, event_date + timedelta(days=1)),
            )
            frame["requested_amount"] = frame.requested_amount.astype("Int64")
            write_partition("app_events", event_date, pa.Table.from_pandas(frame, SCHEMA, preserve_index=False))
            result.read += len(frame)
            result.written += len(frame)
        result.message = f"partitions: {', '.join(map(str, dates))}"


def write_partition(table: str, day: date, data: pa.Table) -> str:
    filesystem, root = open_lake()
    folder = f"{root}/{table}/dt={day:%Y-%m-%d}"
    filesystem.create_dir(folder, recursive=True)
    pq.write_table(data, f"{folder}/part-0.parquet", filesystem=filesystem, compression="zstd")
    return folder


def partition_files(table: str, first: date, last: date) -> list[str]:
    """The files of the partitions between two dates, so a reader never has to scan the whole table."""
    filesystem, root = open_lake()
    files = []
    for n in range((last - first).days + 1):
        folder = f"{root}/{table}/dt={first + timedelta(days=n):%Y-%m-%d}"
        files += [f.path for f in filesystem.get_file_info(fs.FileSelector(folder, allow_not_found=True)) if f.is_file]
    return files


def open_lake() -> tuple[fs.FileSystem, str]:
    uri = settings().lake_uri
    if "://" in uri:
        filesystem, path = fs.FileSystem.from_uri(uri)
        return filesystem, path.rstrip("/")
    return fs.LocalFileSystem(), (ROOT / uri).as_posix()
