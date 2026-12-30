"""Gold tables -> files a human or a BI tool can open.

Two kinds of output:
  * tidy CSVs in exports/ for Power BI, Excel or a notebook
  * one markdown report per state-month in exports/reports/, built from the
    same numbers, so the written summary cannot drift from the data
"""
from __future__ import annotations

import calendar
import re
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame

# A commodity traded in one market on one day is noise in a ranked table, so the
# written report only ranks commodities that clear these bars. The CSVs keep
# every row, and the report says which filter it applied.
MIN_MARKETS = 3
MIN_RECORDS_FOR_MOVERS = 20


def write_csv_export(df: DataFrame, out_dir: Path, name: str) -> pd.DataFrame:
    pdf = df.toPandas()
    out_dir.mkdir(parents=True, exist_ok=True)
    pdf.to_csv(out_dir / f"{name}.csv", index=False)
    return pdf


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", str(text).lower()).strip("-")


def _table(headers: list[str], rows: list[list[str]]) -> str:
    if not rows:
        return "_none in this period_\n"
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    lines += ["| " + " | ".join(r) + " |" for r in rows]
    return "\n".join(lines) + "\n"


def _fmt(value, digits: int = 0) -> str:
    if value is None or pd.isna(value):
        return "-"
    return f"{value:,.{digits}f}"


def _fmt_pct(value, signed: bool = False) -> str:
    if value is None or pd.isna(value):
        return "-"
    return f"{value * 100:+.1f}%" if signed else f"{value * 100:.1f}%"


def render_report(
    scope: str,
    year: int,
    month: int,
    summary: dict,
    commodities: pd.DataFrame,
    generated_by: str = "agri-market-pipeline",
) -> str:
    """One market report. `scope` is a state name or 'All India'."""
    month_name = calendar.month_name[int(month)]
    priced = commodities.dropna(subset=["avg_modal_price"])
    ranked = priced[priced["markets"] >= MIN_MARKETS]
    top_priced = ranked.sort_values("avg_modal_price", ascending=False).head(8)

    movers = commodities.dropna(subset=["mom_pct_change"])
    movers = movers[movers["records"] >= MIN_RECORDS_FOR_MOVERS]
    risers = movers.sort_values("mom_pct_change", ascending=False).head(5)
    fallers = movers.sort_values("mom_pct_change").head(5)
    spreads = ranked.dropna(subset=["avg_spread_pct"]).sort_values("avg_spread_pct", ascending=False).head(5)

    lines: list[str] = []
    lines.append(f"# {scope} mandi price report - {month_name} {year}\n")
    lines.append(
        f"Monthly summary of wholesale mandi prices for {scope} in {month_name} {year}, built from "
        "daily Agmarknet price snapshots. Prices are rupees per quintal. The modal price is the "
        "price at which most of the day's trades happened. The spread is the gap between the day's "
        "minimum and maximum price, as a share of the modal price.\n"
    )

    lines.append("## Headline numbers\n")
    lines.append(f"- Records in this market-month: {int(summary.get('records', 0)):,}")
    lines.append(f"- Markets reporting: {int(summary.get('markets', 0)):,}")
    lines.append(f"- Commodities traded: {int(summary.get('commodities', 0)):,}")
    lines.append(f"- Average modal price across all commodities: Rs {_fmt(summary.get('avg_modal_price'))}")
    lines.append(f"- Average price spread: {_fmt_pct(summary.get('avg_spread_pct'))} of the modal price\n")

    lines.append(f"## Highest-priced commodities\n")
    lines.append(f"Commodities traded in at least {MIN_MARKETS} markets this month.\n")
    lines.append(
        _table(
            ["Commodity", "Category", "Records", "Markets", "Avg modal (Rs/quintal)", "Change vs previous month"],
            [
                [
                    row["commodity"],
                    str(row.get("category", "other")),
                    f"{int(row['records']):,}",
                    f"{int(row['markets']):,}",
                    _fmt(row["avg_modal_price"]),
                    _fmt_pct(row.get("mom_pct_change"), signed=True),
                ]
                for _, row in top_priced.iterrows()
            ],
        )
    )

    movers_note = f"Commodities with at least {MIN_RECORDS_FOR_MOVERS} records in the month.\n"
    lines.append("## Largest month-on-month price increases\n")
    lines.append(movers_note)
    lines.append(
        _table(
            ["Commodity", "Previous month average", "This month average", "Change"],
            [
                [
                    row["commodity"],
                    _fmt(row.get("prev_value")),
                    _fmt(row["avg_modal_price"]),
                    _fmt_pct(row["mom_pct_change"], signed=True),
                ]
                for _, row in risers.iterrows()
            ],
        )
    )

    lines.append("## Largest month-on-month price falls\n")
    lines.append(movers_note)
    lines.append(
        _table(
            ["Commodity", "Previous month average", "This month average", "Change"],
            [
                [
                    row["commodity"],
                    _fmt(row.get("prev_value")),
                    _fmt(row["avg_modal_price"]),
                    _fmt_pct(row["mom_pct_change"], signed=True),
                ]
                for _, row in fallers.iterrows()
            ],
        )
    )

    lines.append("## Widest price spreads\n")
    lines.append("A wide spread means buyers in the same market agreed on very different prices that month.\n")
    lines.append(
        _table(
            ["Commodity", "Average spread", "Avg modal (Rs/quintal)"],
            [
                [row["commodity"], _fmt_pct(row["avg_spread_pct"]), _fmt(row["avg_modal_price"])]
                for _, row in spreads.iterrows()
            ],
        )
    )

    lines.append("---\n")
    lines.append(
        f"Generated by {generated_by} from the gold layer. Month-on-month change compares this "
        "month's average modal price with the previous month's for the same commodity; the first "
        "month in a run has no previous month and shows no change."
    )
    return "\n".join(lines) + "\n"


def write_markdown_reports(
    state_commodity: pd.DataFrame,
    state_summary: pd.DataFrame,
    national: pd.DataFrame,
    out_dir: Path,
    top_states: int = 8,
) -> list[Path]:
    """One national report per month, plus one per top-N state by record count."""
    reports_dir = out_dir / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []

    for (year, month), group in national.groupby(["year", "month"]):
        states = state_summary[(state_summary["year"] == year) & (state_summary["month"] == month)]
        records = group["records"].sum()
        summary = {
            "records": records,
            # markets sit inside one state, so summing per-state distinct counts
            # gives the true national count
            "markets": states["markets"].sum(),
            "commodities": len(group),
            "avg_modal_price": (group["avg_modal_price"] * group["records"]).sum() / records,
            "avg_spread_pct": (group["avg_spread_pct"] * group["records"]).sum() / records,
        }
        text = render_report("All India", year, month, summary, group)
        path = reports_dir / f"national_{int(year)}-{int(month):02d}.md"
        path.write_text(text)
        written.append(path)

    for (year, month), month_summary in state_summary.groupby(["year", "month"]):
        ranked = month_summary.sort_values("records", ascending=False).head(top_states)
        for _, summary_row in ranked.iterrows():
            state = summary_row["state"]
            group = state_commodity[
                (state_commodity["year"] == year)
                & (state_commodity["month"] == month)
                & (state_commodity["state"] == state)
            ]
            if group.empty:
                continue
            text = render_report(state, year, month, summary_row.to_dict(), group)
            path = reports_dir / f"state_{_slug(state)}_{int(year)}-{int(month):02d}.md"
            path.write_text(text)
            written.append(path)

    return written
