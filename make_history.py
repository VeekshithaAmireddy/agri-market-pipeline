"""Generate a seeded synthetic multi-day history from the real single-day extract.

Why this exists: data/raw/agmarknet_2019-03-04.csv is one real trading day
(2,238 rows, 26 states, 326 markets, 156 commodities). One day is enough to test
ingestion and cleaning, but every month-on-month step has nothing to compare
against. This script writes a synthetic follow-on history so the trend steps run
end to end.

How it works:
  * each day is the real snapshot re-priced by a per-commodity random walk
    (~1.2% daily volatility, gently mean-reverting) around the real 4 March price
  * a small share of rows is dropped each day, because not every market reports
    every day
  * a small share of rows is deliberately corrupted (unparseable dates,
    impossible price order, blank commodity, zero price) so the quarantine path
    has real work to do

Every generated file is named agmarknet_synth_*.csv. These numbers are for
testing the pipeline. They are not market data.

    python scripts/make_history.py --days 88
"""
from __future__ import annotations

import argparse
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

BASE = Path("data/raw/agmarknet_2019-03-04.csv")
COLUMNS = ["state", "district", "market", "commodity", "variety", "arrival_date",
           "min_price", "max_price", "modal_price"]


def clean_base(rows: pd.DataFrame) -> pd.DataFrame:
    """Drop rows that are already invalid in the real snapshot.

    The real 4 March file has 28 rows with a zero or negative minimum price and
    14 with the modal price outside the min-max range. Copying those into every
    synthetic day would make them look like fresh daily dirt, so they are
    removed here and the injected corruption below is the only dirt in the
    synthetic files.
    """
    keep = (
        (rows["min_price"] > 0)
        & (rows["max_price"] >= rows["min_price"])
        & (rows["modal_price"] >= rows["min_price"])
        & (rows["modal_price"] <= rows["max_price"])
        & rows["commodity"].notna()
    )
    cleaned = rows.loc[keep].drop_duplicates(
        subset=["state", "district", "market", "commodity", "variety"]
    )
    print(f"base: {len(rows)} rows -> {len(cleaned)} clean rows")
    return cleaned.reset_index(drop=True)


def corrupt(rows: pd.DataFrame, rng: np.random.Generator, rate: float) -> pd.DataFrame:
    """Break a share of rows the way a real feed breaks."""
    if rate <= 0 or rows.empty:
        return rows
    n = max(1, int(len(rows) * rate))
    idx = rng.choice(rows.index, size=n, replace=False)
    kinds = rng.integers(0, 4, size=n)
    for i, kind in zip(idx, kinds):
        if kind == 0:
            rows.at[i, "arrival_date"] = "2019-13-45"
        elif kind == 1:
            rows.at[i, "max_price"] = max(0, int(rows.at[i, "min_price"]) - 100)
        elif kind == 2:
            rows.at[i, "commodity"] = ""
        else:
            rows.at[i, "min_price"] = 0
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=88, help="how many synthetic days to write")
    parser.add_argument("--start", default="2019-03-05", help="first synthetic date (YYYY-MM-DD)")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--drop-rate", type=float, default=0.03, help="share of rows missing on a given day")
    parser.add_argument("--dirty-rate", type=float, default=0.015, help="share of rows deliberately corrupted")
    parser.add_argument("--out", default="data/raw/synthetic")
    args = parser.parse_args()

    base = clean_base(pd.read_csv(BASE, dtype={"arrival_date": str}))
    rng = np.random.default_rng(args.seed)
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    start = date.fromisoformat(args.start)
    commodities = base["commodity"].unique()
    factor = {c: 1.0 for c in commodities}

    for day_offset in range(args.days):
        day = start + timedelta(days=day_offset)
        for c in commodities:
            # random walk with a pull back toward the real price level
            factor[c] = float(np.exp(np.log(factor[c]) * 0.995 + rng.normal(0.0, 0.012)))

        rows = base.copy()
        multiplier = rows["commodity"].map(factor).to_numpy() * rng.normal(1.0, 0.008, len(rows))
        for col in ("min_price", "max_price", "modal_price"):
            rows[col] = (rows[col].to_numpy() * multiplier).round(0).astype("int64")
        rows["max_price"] = rows[["min_price", "max_price"]].max(axis=1)
        rows["min_price"] = rows[["min_price", "modal_price"]].min(axis=1)
        rows["max_price"] = rows[["max_price", "modal_price"]].max(axis=1)
        rows["arrival_date"] = day.strftime("%d/%m/%Y")

        keep = rng.random(len(rows)) >= args.drop_rate
        rows = rows.loc[keep].reset_index(drop=True)
        rows = corrupt(rows, rng, args.dirty_rate)

        path = out_dir / f"agmarknet_synth_{day.isoformat()}.csv"
        rows[COLUMNS].to_csv(path, index=False)

    print(f"wrote {args.days} synthetic day files to {out_dir}/")


if __name__ == "__main__":
    main()
