"""Run one step on Databricks. databricks.yml starts this file once for each task."""

import argparse
import sys

from pyspark.sql import SparkSession

parser = argparse.ArgumentParser()
parser.add_argument("step", choices=["bronze", "silver", "gold", "check"])
parser.add_argument("--root", required=True, help="where the repository is, so that it can be imported")
parser.add_argument("--schema", required=True, help="catalog.schema of the tables")
parser.add_argument("--files", required=True, help="folder with events/ and checkpoints/")
args = parser.parse_args()

sys.path.insert(0, args.root)
from lakehouse import steps  # noqa: E402

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", steps.TIMEZONE)  # days are Vietnamese days, the default is UTC
if args.step == "bronze":
    steps.bronze(spark, args.schema, args.files)
else:
    getattr(steps, args.step)(spark, args.schema)
