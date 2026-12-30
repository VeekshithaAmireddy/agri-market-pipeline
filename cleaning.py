"""Bronze -> silver: parse, validate, deduplicate.

Rows that fail validation are not dropped silently. They go to a quarantine
table with the list of reasons that failed, so a bad source file shows up as a
row count rather than as a wrong average in the report.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from .schemas import DATE_FORMATS, KEY_COLUMNS


def _ensure_audit_columns(df: DataFrame) -> DataFrame:
    if "_ingested_at" not in df.columns:
        df = df.withColumn("_ingested_at", F.current_timestamp())
    if "_source_file" not in df.columns:
        df = df.withColumn("_source_file", F.lit("unknown"))
    return df


def _norm(col_name: str) -> Column:
    """Lower-case, trimmed, single-spaced key used for joins and de-duplication."""
    return F.lower(F.trim(F.regexp_replace(F.col(col_name), r"\s+", " ")))


def _to_price(col_name: str) -> Column:
    """"1,200" / "Rs 1200" / "1200.50" -> 1200.0 / 1200.0 / 1200.5."""
    cleaned = F.regexp_replace(F.col(col_name).cast("string"), r"[^0-9.\-]", "")
    return cleaned.cast("double")


def _to_date(col_name: str) -> Column:
    raw = F.trim(F.col(col_name).cast("string"))
    return F.coalesce(*[F.to_date(raw, fmt) for fmt in DATE_FORMATS])


def add_key_columns(df: DataFrame) -> DataFrame:
    out = df
    for c in KEY_COLUMNS:
        out = out.withColumn(f"{c}_key", _norm(c))
    return out


def parse_columns(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("arrival_date", _to_date("arrival_date"))
        .withColumn("min_price", _to_price("min_price"))
        .withColumn("max_price", _to_price("max_price"))
        .withColumn("modal_price", _to_price("modal_price"))
    )


def flag_invalid_rows(df: DataFrame) -> DataFrame:
    """Attach a `dq_flags` array naming every validation rule a row breaks."""
    checks = [
        ("missing_state", F.col("state_key").isNull() | (F.col("state_key") == "")),
        ("missing_market", F.col("market_key").isNull() | (F.col("market_key") == "")),
        ("missing_commodity", F.col("commodity_key").isNull() | (F.col("commodity_key") == "")),
        ("unparseable_date", F.col("arrival_date").isNull()),
        (
            "missing_price",
            F.col("min_price").isNull()
            | F.col("max_price").isNull()
            | F.col("modal_price").isNull(),
        ),
        ("non_positive_price", (F.col("min_price") <= 0) | (F.col("max_price") <= 0)),
        ("max_below_min", F.col("max_price") < F.col("min_price")),
        (
            "modal_outside_range",
            (F.col("modal_price") < F.col("min_price"))
            | (F.col("modal_price") > F.col("max_price")),
        ),
    ]
    flags = F.array_compact(F.array(*[F.when(cond, F.lit(name)) for name, cond in checks]))
    return df.withColumn("dq_flags", flags)


def dedupe(df: DataFrame) -> DataFrame:
    """Keep one row per (market, commodity, variety, grade, date).

    The same market-day can arrive twice when a corrected file is dropped in
    next to the original. Latest ingest wins.
    """
    keys = [f"{c}_key" for c in KEY_COLUMNS] + ["arrival_date"]
    window = Window.partitionBy(*keys).orderBy(
        F.col("_ingested_at").desc_nulls_last(), F.col("_source_file").desc()
    )
    return (
        df.withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )


def add_derived_columns(df: DataFrame) -> DataFrame:
    spread = F.col("max_price") - F.col("min_price")
    return (
        df.withColumn("price_spread", spread)
        .withColumn(
            "spread_pct",
            F.when(F.col("modal_price") > 0, F.round(spread / F.col("modal_price"), 4)),
        )
        .withColumn("year", F.year("arrival_date"))
        .withColumn("month", F.month("arrival_date"))
        .withColumn("month_start", F.trunc("arrival_date", "month"))
    )


SILVER_COLUMNS = [
    "state", "district", "market", "commodity", "variety", "grade",
    "state_key", "district_key", "market_key", "commodity_key", "variety_key", "grade_key",
    "arrival_date", "month_start", "year", "month",
    "min_price", "max_price", "modal_price", "price_spread", "spread_pct",
    "_source_file", "_ingested_at", "dq_flags",
]


def to_silver(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (valid_rows, quarantined_rows)."""
    staged = (
        _ensure_audit_columns(df)
        .transform(add_key_columns)
        .transform(parse_columns)
        .transform(add_derived_columns)
        .transform(flag_invalid_rows)
    )
    valid = staged.filter(F.size("dq_flags") == 0).transform(dedupe).select(*SILVER_COLUMNS)
    quarantine = staged.filter(F.size("dq_flags") > 0).select(*SILVER_COLUMNS)
    return valid, quarantine
