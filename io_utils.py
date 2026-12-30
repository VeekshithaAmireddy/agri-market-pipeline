"""Reading raw files and writing the parquet lake."""
from __future__ import annotations

import glob as globlib
import os
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .schemas import enforce_contract


def raw_files(pattern: str) -> list[str]:
    return sorted(os.path.abspath(p) for p in globlib.glob(pattern, recursive=True))


def _header_of(path: str, jvm) -> str:
    """Read the first line of a file through Hadoop's filesystem API.

    Going through Hadoop rather than open() means this also works when the raw
    path is on HDFS, S3 or a Databricks mount.
    """
    conf = jvm.org.apache.hadoop.conf.Configuration()
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(conf)
    stream = fs.open(hadoop_path)
    reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream, "UTF-8"))
    try:
        return reader.readLine()
    finally:
        reader.close()


def group_by_header(spark: SparkSession, files: list[str]) -> dict[tuple[str, ...], list[str]]:
    """Group files by their header row.

    Spark infers one schema from the first CSV it opens and then applies it to
    every other file by position. Mix that with a feed that adds or drops a
    column and every value after that column silently shifts one place to the
    right. Grouping by header first means each shape is read with its own
    header, then unioned by name.
    """
    groups: dict[tuple[str, ...], list[str]] = {}
    jvm = spark._jvm
    for path in files:
        header = _header_of(path, jvm)
        key = tuple(part.strip().lower() for part in (header or "").split(","))
        groups.setdefault(key, []).append(path)
    return groups


def read_raw(spark: SparkSession, pattern: str, verbose: bool = True) -> DataFrame:
    """Read every CSV matching the glob as strings, tagged with its source file.

    Everything is read as string on purpose: prices arrive as "1,200", "Rs 1200"
    or "1200.50", and dates in at least three formats. Casting happens once, in
    the silver step, where the parsing rules are tested.
    """
    files = raw_files(pattern)
    if not files:
        raise FileNotFoundError(f"no raw files matched {pattern!r} (run from the project root)")

    frames: list[DataFrame] = []
    for header, paths in group_by_header(spark, files).items():
        if verbose:
            print(f"[ingest]  {len(paths):>4} file(s), {len(header)} columns: {', '.join(header[:4])}...")
        df = (
            spark.read.option("header", True)
            .option("mode", "PERMISSIVE")
            .option("multiLine", True)
            .option("escape", '"')
            .option("inferSchema", False)
            .csv(paths)
        )
        df = enforce_contract(df)
        frames.append(
            df.withColumn("_source_file", F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1))
            .withColumn("_ingested_at", F.current_timestamp())
        )
    return reduce(lambda left, right: left.unionByName(right), frames)


def write_parquet(df: DataFrame, path: str, partition_by: list[str] | None = None, mode: str = "overwrite") -> None:
    writer = df.write.mode(mode).option("compression", "snappy")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.parquet(path)


def table_size(path: str) -> int:
    """Bytes on disk for a parquet table (a cheap sanity number for the run log)."""
    total = 0
    for root, _dirs, files in os.walk(path):
        for f in files:
            total += os.path.getsize(os.path.join(root, f))
    return total
