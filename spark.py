"""SparkSession construction."""
from __future__ import annotations

from pyspark.sql import SparkSession

from .config import Config


def build_spark(cfg: Config) -> SparkSession:
    spark = (
        SparkSession.builder.appName(cfg.spark.app_name)
        .master(cfg.spark.master)
        .config("spark.sql.shuffle.partitions", str(cfg.spark.shuffle_partitions))
        # overwrite only the partitions a run actually touches
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        # keep small-file noise down when writing the partitioned gold layer
        .config("spark.sql.files.maxRecordsPerFile", "200000")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
