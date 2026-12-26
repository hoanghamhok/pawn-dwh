"""Bronze, silver and gold for the app events, for Databricks serverless compute.

    events/dt=*/  ->  bronze_events  ->  silver_events, silver_rejects  ->  gold_visits  ->  gold_app_funnel

What makes an event usable (pipeline/event_rules.py) and what a visit is (pipeline/visits.py) is the code that the
warehouse uses too. Every row keeps the time it was loaded. A step takes up what is newer than its own last result and
repeats that last batch, so it can be run again at any moment, and a day on which it failed is not left out.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from pyspark import cloudpickle
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from pipeline import event_rules
from pipeline.visits import sessionize

TIMEZONE = "Asia/Ho_Chi_Minh"
MAX_REJECTED = 0.02

# Python functions run on other machines, which do not have this repository: send the rules along with them.
cloudpickle.register_pickle_by_value(event_rules)


def bronze(spark: SparkSession, schema: str, files: str, source: str = "cloudFiles") -> None:
    """Add the lines of files not seen before, unchanged. Auto Loader remembers in its checkpoint what it has read."""
    spark.sql(f"""create table if not exists {schema}.bronze_events
        (message binary, source_file string, batch_date date, loaded_at timestamp) using delta""")
    options = {"cloudFiles.format": "text"} if source == "cloudFiles" else {}
    path = F.col("_metadata.file_path")
    lines = (
        spark.readStream.format(source).options(**options).schema("value string").load(f"{files}/events/dt=*/")
        .select(
            F.col("value").cast("binary").alias("message"),  # the bytes, as they need not be valid text
            path.alias("source_file"),
            F.regexp_extract(path, r"dt=(\d{4}-\d\d-\d\d)", 1).try_cast("date").alias("batch_date"),
            F.current_timestamp().alias("loaded_at"),
        )
    )
    (
        lines.writeStream.format("delta").option("checkpointLocation", f"{files}/checkpoints/bronze_events")
        .trigger(availableNow=True)  # read what is there and stop, so nothing is paid for while waiting
        .toTable(f"{schema}.bronze_events")
        .awaitTermination()
    )


def silver(spark: SparkSession, schema: str) -> None:
    """Split the lines into events, each one once, and rejects with the reason."""
    spark.sql(f"""create table if not exists {schema}.silver_events
        (event_id string, event_type string, event_time timestamp, device_id string, platform string,
         application_id string, product_code string, requested_amount bigint, batch_date date, loaded_at timestamp)
        using delta""")
    spark.sql(f"""create table if not exists {schema}.silver_rejects
        (reason string, message string, source_file string, batch_date date, loaded_at timestamp) using delta""")

    @F.udf("reason string, event_id string, event_type string, event_time timestamp, device_id string,"
           " platform string, application_id string, properties string")
    def parse(message: bytes, batch_date: date | None) -> dict:
        if batch_date is None:
            return {"reason": "folder without a date"}
        now = datetime.combine(batch_date + timedelta(days=1), time.min, ZoneInfo(TIMEZONE))
        try:
            return event_rules.parse(bytes(message), now)
        except ValueError as error:
            return {"reason": str(error)}

    new = f"loaded_at >= {_newest(spark, f'{schema}.silver_events')}"
    lines = (spark.table(f"{schema}.bronze_events").where(new)
             .withColumn("event", parse("message", "batch_date")))

    # The rejects go first: once silver_events is written, this batch counts as done.
    (
        lines.where("event.reason is not null")
        .selectExpr("event.reason", "make_valid_utf8(cast(message as string)) as message", "source_file", "batch_date",
                    "loaded_at")
        .write.format("delta").mode("overwrite").option("replaceWhere", new).saveAsTable(f"{schema}.silver_rejects")
    )
    first = Window.partitionBy("event_id").orderBy("batch_date", "loaded_at", "message")
    events = (
        lines.where("event.reason is null")
        .select(
            "event.event_id", "event.event_type", "event.event_time", "event.device_id", "event.platform",
            "event.application_id",
            F.get_json_object("event.properties", "$.product_code").alias("product_code"),
            F.get_json_object("event.properties", "$.requested_amount").cast("bigint").alias("requested_amount"),
            "batch_date", "loaded_at", "message",
        )
        .withColumn("copy", F.row_number().over(first)).where("copy = 1").drop("copy", "message")
    )
    events.createOrReplaceTempView("new_events")
    spark.sql(f"""merge into {schema}.silver_events t using new_events n on t.event_id = n.event_id
        when not matched then insert *""")


def gold(spark: SparkSession, schema: str) -> None:
    """Rebuild the visits that the new events can belong to, as pipeline/sessionize.py does for the warehouse."""
    spark.sql(f"""create table if not exists {schema}.gold_visits
        (session_id string, session_date date, device_id string, platform string, started_at timestamp,
         ended_at timestamp, event_count int, duration_seconds int, furthest_step int, application_id string,
         product_code string, loaded_at timestamp) using delta""")
    spark.sql(f"""create or replace view {schema}.gold_app_funnel as
        select session_date, platform, count(*) as visits,
               count_if(furthest_step >= 2) as viewed_product,
               count_if(furthest_step >= 3) as started_application,
               count_if(furthest_step >= 4) as submitted_documents,
               count_if(furthest_step >= 5) as submitted_application,
               count_if(furthest_step >= 6) as approved,
               round(avg(duration_seconds)) as average_seconds
        from {schema}.gold_visits group by session_date, platform""")
    events = spark.table(f"{schema}.silver_events").withColumn("day", F.to_date("event_time"))
    new = events.where(f"loaded_at >= {_newest(spark, f'{schema}.gold_visits')}")
    oldest, last = new.agg(F.min("day"), F.max("day")).first()
    if oldest is None:
        return
    first = oldest - timedelta(days=1)  # an event just after midnight can belong to a visit that began before it
    days = f"session_date >= '{first}' and session_date <= '{last}'"
    visits = (
        # One more day, so a visit that crosses midnight into the first day is not mistaken for a new one.
        sessionize(events.where(F.col("day").between(first - timedelta(days=1), last)))
        .where(days)
        .withColumn("loaded_at", F.expr(_newest(spark, f"{schema}.silver_events")))
    )
    # Delta replaces these days in one transaction, so a reader sees either the old visits or the new ones.
    (visits.select(*spark.table(f"{schema}.gold_visits").columns)
     .write.format("delta").mode("overwrite").option("replaceWhere", days).saveAsTable(f"{schema}.gold_visits"))


def check(spark: SparkSession, schema: str) -> None:
    """Fail the job if the tables contradict each other."""
    checks = {
        "every event is there once":
            f"select count(*) = count(distinct event_id) from {schema}.silver_events",
        "every visit is there once":
            f"select count(*) = count(distinct session_id) from {schema}.gold_visits",
        "every event belongs to one visit":
            f"select (select count(*) from {schema}.silver_events)"
            f" = (select coalesce(sum(event_count), 0) from {schema}.gold_visits)",
        f"at most {MAX_REJECTED:.0%} of the lines are unusable":
            f"select (select count(*) from {schema}.silver_rejects)"
            f" <= {MAX_REJECTED} * (select count(*) from {schema}.bronze_events)",
    }
    failed = []
    for name, query in checks.items():
        passed = spark.sql(query).first()[0]
        print("passed" if passed else "FAILED", name)
        if not passed:
            failed.append(name)
    if failed:
        raise RuntimeError("checks failed: " + "; ".join(failed))


def _newest(spark: SparkSession, table: str) -> str:
    """When the last rows of a table were loaded, as SQL."""
    return spark.sql(f"""select concat("timestamp'", date_format(coalesce(max(loaded_at), timestamp'1970-01-01'),
        'yyyy-MM-dd HH:mm:ss.SSSSSS'), "'") from {table}""").first()[0]
