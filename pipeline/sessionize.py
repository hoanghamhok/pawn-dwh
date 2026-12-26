"""Spark job: group app events into visits.

The job reads the lake rather than the warehouse, so its cost does not fall on the database. It runs on one machine
here. The grouping itself is in visits.py, which the Databricks version of this step (lakehouse/) uses as well.
"""

from __future__ import annotations

import os
from datetime import date, timedelta
from pathlib import Path

import pyarrow.parquet as pq
from psycopg.conninfo import conninfo_to_dict
from pyarrow import fs
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline import ops
from pipeline.config import ROOT, TIMEZONE, settings
from pipeline.db import connect
from pipeline.lake import open_lake, partition_files
from pipeline.visits import sessionize

JDBC_JAR = ROOT / "data" / "jars" / "postgresql-42.7.15.jar"


def build_sessions(day: date) -> None:
    """Rebuild the visits that the events of this batch can belong to.

    That is normally today, yesterday (late events) and the evening before that. After an outage the batch holds the
    events of several days, and all of those are rebuilt.
    """
    with ops.step("sessions", day) as result:
        with connect(settings().dwh_dsn) as conn:
            oldest, last = conn.execute("select min(event_time)::date, max(event_time)::date from raw.app_events"
                                        " where _batch_date = %s", (day,)).fetchone()
        if oldest is None:
            result.message = "no new events"
            return
        first = oldest - timedelta(days=1)  # an event just after midnight can belong to a visit that began before it
        result.message = f"visits from {first} to {last}"
        # Read one more day, so a visit that crosses midnight into the first day is not mistaken for a new one.
        files = partition_files("app_events", first - timedelta(days=1), last)
        spark = spark_session()
        spark.sparkContext.setLogLevel("ERROR")
        try:
            events = read_events(spark, files)
            result.read = events.count()
            sessions = sessionize(events).where(F.col("session_date").between(first, last))
            result.written = _replace(sessions, first, last)
        finally:
            spark.stop()


def read_events(spark: SparkSession, files: list[str]) -> DataFrame:
    filesystem, _ = open_lake()
    if isinstance(filesystem, fs.LocalFileSystem):
        return spark.read.parquet(*files)
    # To read S3 by itself, Spark needs about 600 MB of extra libraries. A few days of events are small enough to be
    # fetched by the driver instead.
    return spark.createDataFrame(pq.ParquetDataset(files, filesystem=filesystem, partitioning=None).read())


def spark_session() -> SparkSession:
    """Needs Java 17 or 21, found through JAVA_HOME or the PATH, and the PostgreSQL JDBC driver."""
    jar = Path(os.environ.get("JDBC_JAR", JDBC_JAR))
    if not jar.exists():
        raise FileNotFoundError(f"{jar} is missing: run scripts/get_jdbc_driver.sh")
    return (
        SparkSession.builder.appName("sessionize-app-events")
        .master("local[2]")
        # Nothing outside this machine needs to reach the driver, so do not listen on the network.
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.extraClassPath", str(jar))
        .config("spark.driver.memory", "1g")
        .config("spark.driver.extraJavaOptions", f"-Duser.timezone={TIMEZONE}")
        .config("spark.sql.session.timeZone", TIMEZONE)
        .config("spark.sql.shuffle.partitions", "4")  # the default of 200 only adds overhead at this size
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def _replace(sessions: DataFrame, first: date, last: date) -> int:
    """Write to a side table first, then swap the days in one transaction, so readers never see a gap."""
    db = conninfo_to_dict(settings().dwh_dsn)
    url = f"jdbc:postgresql://{db['host']}:{db['port']}/{db['dbname']}"
    login = {"user": db["user"], "password": db["password"], "driver": "org.postgresql.Driver"}
    sessions.write.jdbc(url, "raw._app_sessions_load", mode="overwrite", properties=login)
    columns = ", ".join(sessions.columns)
    with connect(settings().dwh_dsn) as conn:
        conn.execute("delete from raw.app_sessions where session_date between %s and %s", (first, last))
        written = conn.execute(
            f"insert into raw.app_sessions ({columns}) select {columns} from raw._app_sessions_load").rowcount
        conn.execute("drop table raw._app_sessions_load")
        conn.execute("analyze raw.app_sessions")
    return written
