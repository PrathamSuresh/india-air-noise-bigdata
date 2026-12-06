"""Shared SparkSession builder so every notebook uses the same settings."""
import os

from pyspark.sql import SparkSession

from src.utils import ROOT, load_config


def get_spark(app_name: str | None = None) -> SparkSession:
    cfg = load_config()
    driver_mem = os.environ.get(cfg["spark"]["driver_memory_env"], "4g")
    spark = (
        SparkSession.builder.master("local[*]")  # local mode: driver + executors in one JVM, all cores
        .appName(app_name or cfg["spark"]["app_name"])
        .config("spark.driver.memory", driver_mem)
        # Fewer shuffle partitions than the default 200: on one laptop 200 tiny tasks is pure overhead.
        .config("spark.sql.shuffle.partitions", cfg["spark"]["shuffle_partitions"])
        # Store and compute every timestamp in IST so "hour of day" means local hour.
        .config("spark.sql.session.timeZone", cfg["dates"]["timezone"])
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        # Spark 4 turns ANSI mode on by default (bad casts raise errors). Raw sensor feeds contain junk
        # strings, so we keep the classic behaviour: an unparseable value becomes NULL and is counted later.
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        # Spill/shuffle files go to the project folder (Windows NTFS via the bind mount), NOT the container's /tmp.
        # Why: /tmp lives in Docker's virtual disk (VHDX), which grows but never shrinks; on this laptop it filled C:
        # twice. On NTFS the space comes back as soon as Spark deletes its temp files.
        .config("spark.local.dir", str(ROOT / "data" / "_spark_tmp"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
