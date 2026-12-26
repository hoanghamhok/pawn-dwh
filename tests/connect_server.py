"""Spark with Delta Lake behind Spark Connect, which is the only way in on Databricks serverless compute.

    python tests/connect_server.py PORT FOLDER JARS    (stops when its input is closed)

The tables go into FOLDER. JARS holds what scripts/get_delta_jars.sh downloads.

It is a process of its own and knows nothing of this repository, just like a cluster.
"""

import os
import sys

from pyspark.sql import SparkSession

port, folder, jars = sys.argv[1:]
builder = (
    SparkSession.builder.master("local[2]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.driver.memory", "1g")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "1")  # the tables have a handful of rows
    .config("spark.databricks.delta.snapshotPartitions", "1")
    .config("spark.plugins", "org.apache.spark.sql.connect.SparkConnectPlugin")
    .config("spark.connect.grpc.binding.address", "127.0.0.1")
    .config("spark.connect.grpc.binding.port", port)
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.driver.extraClassPath", f"{jars}/*")
    .config("spark.sql.warehouse.dir", f"{folder}/tables")
)
if os.name == "nt":  # Hadoop needs an extra program to write files on Windows; these classes do without
    builder = (
        builder.config("spark.hadoop.fs.file.impl", "com.globalmentor.apache.hadoop.fs.BareLocalFileSystem")
        .config("spark.delta.logStore.file.impl", "io.delta.storage.LocalLogStore")
        .config("spark.sql.streaming.checkpointFileManagerClass",
                "org.apache.spark.sql.execution.streaming.checkpointing.FileSystemBasedCheckpointFileManager")
    )
spark = builder.getOrCreate()
print("ready", flush=True)
sys.stdin.read()
spark.stop()
