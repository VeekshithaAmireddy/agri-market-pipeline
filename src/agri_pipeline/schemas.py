"""Column contract for Agmarknet extracts.

Two source files in this repo prove why the contract is by *name*, not position:
her original extract has no `grade` column, the live data.gov.in feed does.
Reading with an explicit positional schema would silently shift every column
on the file that lacks it, so we read everything as string and check names.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

REQUIRED_COLUMNS = (
    "state",
    "district",
    "market",
    "commodity",
    "variety",
    "arrival_date",
    "min_price",
    "max_price",
    "modal_price",
)

# Columns that may be absent; filled with NULL when the file does not carry them.
OPTIONAL_COLUMNS = ("grade",)

KEY_COLUMNS = ("state", "district", "market", "commodity", "variety", "grade")

# Agmarknet publishes dd/mm/yyyy; older extracts and hand-edited files vary.
DATE_FORMATS = (
    "dd-MM-yyyy",
    "dd/MM/yyyy",
    "yyyy-MM-dd",
    "dd-MMM-yyyy",
    "dd MMM yyyy",
    "yyyy/MM/dd",
)


class SchemaContractError(ValueError):
    """Raised when a raw file does not carry the columns the pipeline needs."""


def enforce_contract(df: DataFrame) -> DataFrame:
    """Check required columns exist, fill optional ones, return canonical order."""
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise SchemaContractError(
            f"raw input is missing required columns {missing}; file has {df.columns}"
        )
    out = df
    for name in OPTIONAL_COLUMNS:
        if name not in out.columns:
            out = out.withColumn(name, F.lit(None).cast("string"))
    ordered = (
        list(REQUIRED_COLUMNS[:5]) + list(OPTIONAL_COLUMNS) + list(REQUIRED_COLUMNS[5:])
    )
    return out.select(*ordered)
