"""Data quality gate.

Every check returns an observed value and an expectation. Critical failures
stop the run (non-zero exit) so a scheduler never publishes a report built on a
broken ingest. Warnings are reported and the run continues.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import QualityConfig
from .schemas import KEY_COLUMNS


class QualityGateError(RuntimeError):
    """Raised when a critical data quality check fails."""


@dataclass
class CheckResult:
    name: str
    description: str
    observed: Any
    expected: str
    passed: bool
    critical: bool


def _check(name: str, description: str, observed: Any, expected: str, passed: bool, critical: bool) -> CheckResult:
    return CheckResult(
        name=name,
        description=description,
        observed=observed,
        expected=expected,
        passed=bool(passed),
        critical=critical,
    )


def run_quality_checks(
    valid: DataFrame,
    quarantine: DataFrame,
    cfg: QualityConfig,
) -> dict:
    key_cols = [f"{c}_key" for c in KEY_COLUMNS]

    stats = valid.agg(
        F.count("*").alias("rows"),
        # coalesce first: countDistinct drops rows that hold a NULL, and `grade`
        # is legitimately absent in some extracts
        F.countDistinct(
            *[F.coalesce(F.col(c), F.lit("~null~")) for c in key_cols],
            F.col("arrival_date"),
        ).alias("distinct_keys"),
        F.countDistinct("state_key").alias("states"),
        F.countDistinct("commodity_key").alias("commodities"),
        F.sum(F.when(F.col("arrival_date") > F.current_date(), 1).otherwise(0)).alias("future_dates"),
        F.sum(
            F.when(F.col("arrival_date") < F.lit("2000-01-01").cast("date"), 1).otherwise(0)
        ).alias("pre_2000_dates"),
        F.sum(
            F.when(
                (F.col("modal_price") < F.col("min_price"))
                | (F.col("modal_price") > F.col("max_price")),
                1,
            ).otherwise(0)
        ).alias("price_order_violations"),
        F.sum(F.when(F.col("state_key").isNull(), 1).otherwise(0)).alias("null_keys"),
        F.min("arrival_date").alias("min_date"),
        F.max("arrival_date").alias("max_date"),
    ).collect()[0]

    rows = int(stats["rows"] or 0)
    quarantined = int(quarantine.count())
    total = rows + quarantined
    quarantine_pct = round(100.0 * quarantined / total, 3) if total else 0.0

    checks = [
        _check(
            "row_count",
            "the run read a plausible number of rows",
            rows,
            f">= {cfg.min_rows}",
            rows >= cfg.min_rows,
            critical=True,
        ),
        _check(
            "no_duplicate_keys",
            "one row per market/commodity/variety/grade/date",
            rows - int(stats["distinct_keys"] or 0),
            "0 duplicates",
            rows == int(stats["distinct_keys"] or 0),
            critical=True,
        ),
        _check(
            "no_null_keys",
            "state/market/commodity keys are populated",
            int(stats["null_keys"] or 0),
            "0 nulls",
            int(stats["null_keys"] or 0) == 0,
            critical=True,
        ),
        _check(
            "price_order",
            "min <= modal <= max on every row",
            int(stats["price_order_violations"] or 0),
            "0 violations",
            int(stats["price_order_violations"] or 0) == 0,
            critical=True,
        ),
        _check(
            "state_coverage",
            "enough states present to be a national extract",
            int(stats["states"] or 0),
            f">= {cfg.min_states}",
            int(stats["states"] or 0) >= cfg.min_states,
            critical=True,
        ),
        _check(
            "no_future_dates",
            "no arrival date after today",
            int(stats["future_dates"] or 0),
            "0 rows",
            int(stats["future_dates"] or 0) == 0,
            critical=False,
        ),
        _check(
            "no_pre_2000_dates",
            "no arrival date before 2000 (usually a parse failure)",
            int(stats["pre_2000_dates"] or 0),
            "0 rows",
            int(stats["pre_2000_dates"] or 0) == 0,
            critical=False,
        ),
        _check(
            "quarantine_rate",
            "share of rows rejected into quarantine",
            quarantine_pct,
            f"<= {cfg.max_quarantine_pct}%",
            quarantine_pct <= cfg.max_quarantine_pct,
            critical=False,
        ),
    ]

    failed_critical = [c for c in checks if c.critical and not c.passed]
    return {
        "passed": not failed_critical,
        "critical_failures": [c.name for c in failed_critical],
        "warnings": [c.name for c in checks if not c.critical and not c.passed],
        "stats": {
            "valid_rows": rows,
            "quarantined_rows": quarantined,
            "quarantine_pct": quarantine_pct,
            "distinct_states": int(stats["states"] or 0),
            "distinct_commodities": int(stats["commodities"] or 0),
            "min_date": str(stats["min_date"]),
            "max_date": str(stats["max_date"]),
        },
        "checks": [asdict(c) for c in checks],
    }


def enforce(report: dict, cfg: QualityConfig) -> None:
    if report["passed"] or not cfg.fail_on_critical:
        return
    details = ", ".join(report["critical_failures"])
    raise QualityGateError(f"critical data quality checks failed: {details}")
