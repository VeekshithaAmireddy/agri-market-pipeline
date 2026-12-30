"""Silver -> gold: the tables the reports and BI dashboards are built from."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def _with_mom(df: DataFrame, value_col: str, partition_cols: list[str]) -> DataFrame:
    """Add previous-period value and percent change within each partition."""
    window = Window.partitionBy(*partition_cols).orderBy("year", "month")
    prev = F.lag(F.col(value_col)).over(window)
    return (
        df.withColumn("prev_value", F.round(prev, 2))
        .withColumn(
            "mom_pct_change",
            F.when(prev > 0, F.round(F.col(value_col) / prev - 1, 4)),
        )
    )


def commodity_monthly(valid: DataFrame) -> DataFrame:
    """National monthly price level per commodity, with month-on-month change."""
    base = valid.groupBy("year", "month", "commodity_key", "commodity").agg(
        F.count("*").alias("records"),
        F.countDistinct("market_key").alias("markets"),
        F.round(F.avg("modal_price"), 2).alias("avg_modal_price"),
        F.round(F.percentile_approx("modal_price", 0.5), 2).alias("median_modal_price"),
        F.round(F.min("min_price"), 2).alias("min_price"),
        F.round(F.max("max_price"), 2).alias("max_price"),
        F.round(F.avg("spread_pct"), 4).alias("avg_spread_pct"),
    )
    return _with_mom(base, "avg_modal_price", ["commodity_key"])


def state_commodity_monthly(valid: DataFrame) -> DataFrame:
    """Same view, split by state. This is what the written reports read from."""
    base = valid.groupBy("year", "month", "state", "state_key", "commodity_key", "commodity").agg(
        F.count("*").alias("records"),
        F.countDistinct("market_key").alias("markets"),
        F.round(F.avg("modal_price"), 2).alias("avg_modal_price"),
        F.round(F.avg("spread_pct"), 4).alias("avg_spread_pct"),
    )
    return _with_mom(base, "avg_modal_price", ["state_key", "commodity_key"])


def market_monthly(valid: DataFrame) -> DataFrame:
    """Per market: how many commodities it trades and how wide its spreads run."""
    return valid.groupBy("year", "month", "state", "state_key", "market", "market_key").agg(
        F.count("*").alias("records"),
        F.countDistinct("commodity_key").alias("commodities"),
        F.round(F.avg("modal_price"), 2).alias("avg_modal_price"),
        F.round(F.avg("spread_pct"), 4).alias("avg_spread_pct"),
        F.round(F.max("spread_pct"), 4).alias("max_spread_pct"),
    )


def state_month_summary(valid: DataFrame) -> DataFrame:
    return valid.groupBy("year", "month", "state", "state_key").agg(
        F.count("*").alias("records"),
        F.countDistinct("market_key").alias("markets"),
        F.countDistinct("commodity_key").alias("commodities"),
        F.round(F.avg("modal_price"), 2).alias("avg_modal_price"),
        F.round(F.avg("spread_pct"), 4).alias("avg_spread_pct"),
    )


def attach_category(df: DataFrame, spark: SparkSession, reference_dir: str) -> DataFrame:
    """Broadcast-join the small commodity -> category lookup.

    A commodity the lookup does not know is not dropped: it lands in "other",
    and the unmatched keys are visible in the run log.
    """
    ref = spark.read.option("header", True).csv(f"{reference_dir}/commodity_categories.csv")
    ref = ref.select(
        F.lower(F.trim(F.col("commodity_key"))).alias("commodity_key"),
        F.trim(F.col("category")).alias("category"),
    )
    return df.join(F.broadcast(ref), on="commodity_key", how="left").fillna({"category": "other"})
