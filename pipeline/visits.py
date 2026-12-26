"""Group app events into visits, in plain Spark: the same function runs on this machine and on Databricks.

A visit (session) ends after 30 minutes without activity.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

SESSION_GAP_SECONDS = 30 * 60
STEPS = {"app_open": 1, "view_product": 2, "start_application": 3, "submit_documents": 4, "submit_application": 5,
         "application_rejected": 5, "application_approved": 6}


def sessionize(events: DataFrame) -> DataFrame:
    step = F.coalesce(*(F.when(F.col("event_type") == name, F.lit(n)) for name, n in STEPS.items()))
    by_device = Window.partitionBy("device_id").orderBy("event_time", "event_id")
    idle = F.unix_timestamp("event_time") - F.unix_timestamp(F.lag("event_time").over(by_device))
    return (
        events.withColumn("step", step)
        .withColumn("is_start", F.when(idle.isNull() | (idle > SESSION_GAP_SECONDS), 1).otherwise(0))
        .withColumn("visit", F.sum("is_start").over(by_device))  # running count of starts numbers the visits
        .groupBy("device_id", "visit")
        .agg(
            F.first("platform").alias("platform"),
            F.min("event_time").alias("started_at"),
            F.max("event_time").alias("ended_at"),
            F.count("*").cast("int").alias("event_count"),
            F.max("step").alias("furthest_step"),
            F.max_by("application_id", F.when(F.col("application_id").isNotNull(), F.col("event_time")))
            .alias("application_id"),
            F.max_by("product_code", F.when(F.col("product_code").isNotNull(), F.col("event_time")))
            .alias("product_code"),
        )
        .withColumn("session_id", F.md5(F.concat_ws("|", "device_id", F.unix_timestamp("started_at"))))
        .withColumn("session_date", F.to_date("started_at"))
        .withColumn("duration_seconds",
                    (F.unix_timestamp("ended_at") - F.unix_timestamp("started_at")).cast("int"))
        .drop("visit")
    )
