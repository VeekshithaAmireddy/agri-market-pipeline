"""Command line entry point.

Every stage reads the previous stage's parquet table, so a run can be split,
re-run from the middle, or inspected between steps:

    PYTHONPATH=src python -m agri_pipeline.cli run      --config config/local.yaml
    PYTHONPATH=src python -m agri_pipeline.cli quality  --config config/local.yaml
    PYTHONPATH=src python -m agri_pipeline.cli report   --config config/local.yaml

`run` chains ingest -> silver -> quality -> gold -> report in one Spark session.
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from .cleaning import to_silver
from .config import Config
from .features import (
    attach_category,
    commodity_monthly,
    market_monthly,
    state_commodity_monthly,
    state_month_summary,
)
from .io_utils import raw_files, read_raw, table_size, write_parquet
from .quality import QualityGateError, enforce, run_quality_checks
from .report import write_csv_export, write_markdown_reports
from .spark import build_spark


def log(message: str) -> None:
    print(message, flush=True)


# --------------------------------------------------------------------------- stages


def stage_ingest(cfg: Config, spark) -> dict:
    files = raw_files(cfg.paths.raw_glob)
    log(f"[ingest]  {len(files)} raw file(s) matched {cfg.paths.raw_glob}")
    raw = read_raw(spark, cfg.paths.raw_glob)
    rows = raw.count()
    if rows == 0:
        raise SystemExit("no rows read - check the raw glob and that files have a header row")
    write_parquet(raw, cfg.table_path("bronze", "prices"))
    log(f"[bronze]  {rows:,} raw rows written to {cfg.table_path('bronze', 'prices')}")
    return {"raw_rows": rows, "raw_files": len(files)}


def stage_silver(cfg: Config, spark) -> dict:
    bronze = spark.read.parquet(cfg.table_path("bronze", "prices"))
    valid, quarantine = to_silver(bronze)
    valid_rows = valid.count()
    write_parquet(valid, cfg.table_path("silver", "prices"), partition_by=["year", "month"])
    write_parquet(quarantine, cfg.table_path("silver", "quarantine"))
    log(f"[silver]  {valid_rows:,} valid rows, {quarantine.count():,} quarantined")
    return {"valid_rows": valid_rows}


def stage_quality(cfg: Config, spark) -> dict:
    valid = spark.read.parquet(cfg.table_path("silver", "prices"))
    quarantine = spark.read.parquet(cfg.table_path("silver", "quarantine"))
    report = run_quality_checks(valid, quarantine, cfg.quality)
    out = Path(cfg.paths.exports_dir) / "quality_report.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, default=str))
    status = "PASS" if report["passed"] else "FAIL"
    stats = report["stats"]
    log(
        f"[quality] {status}: {stats['valid_rows']:,} valid rows, {stats['quarantine_pct']}% quarantined, "
        f"{stats['distinct_states']} states, {stats['min_date']} to {stats['max_date']}"
    )
    for check in report["checks"]:
        if not check["passed"]:
            mark = "FAIL" if check["critical"] else "warn"
            log(f"[quality]   [{mark}] {check['name']}: observed {check['observed']}, expected {check['expected']}")
    return report


def stage_gold(cfg: Config, spark) -> dict:
    valid = spark.read.parquet(cfg.table_path("silver", "prices"))
    tables = {
        "commodity_monthly": attach_category(commodity_monthly(valid), spark, cfg.paths.reference_dir),
        "state_commodity_monthly": attach_category(
            state_commodity_monthly(valid), spark, cfg.paths.reference_dir
        ),
        "market_monthly": market_monthly(valid),
        "state_month_summary": state_month_summary(valid),
    }
    counts = {}
    for name, df in tables.items():
        write_parquet(df, cfg.table_path("gold", name), partition_by=["year", "month"])
        counts[name] = df.count()
        log(f"[gold]    {name}: {counts[name]:,} rows")
    return counts


def stage_report(cfg: Config, spark, report_states: int = 8) -> dict:
    exports_dir = Path(cfg.paths.exports_dir)
    frames = {}
    for name in ("commodity_monthly", "state_commodity_monthly", "market_monthly", "state_month_summary"):
        df = spark.read.parquet(cfg.table_path("gold", name))
        frames[name] = write_csv_export(df, exports_dir, name)
    log(f"[export]  {len(frames)} CSV(s) in {exports_dir}/")

    reports = write_markdown_reports(
        frames["state_commodity_monthly"],
        frames["state_month_summary"],
        frames["commodity_monthly"],
        exports_dir,
        top_states=report_states,
    )
    log(f"[reports] {len(reports)} markdown report(s) in {exports_dir}/reports/")
    return {"reports": len(reports), "exports": len(frames)}


def _write_run_log(cfg: Config, started: float, extra: dict) -> None:
    quality_path = Path(cfg.paths.exports_dir) / "quality_report.json"
    quality = json.loads(quality_path.read_text()) if quality_path.exists() else {}
    payload = {
        "seconds": round(time.time() - started, 1),
        "warehouse_bytes": table_size(cfg.paths.warehouse) if Path(cfg.paths.warehouse).exists() else 0,
        "quality_passed": quality.get("passed"),
        "date_range": [quality.get("stats", {}).get("min_date"), quality.get("stats", {}).get("max_date")],
        **extra,
    }
    out = Path(cfg.paths.exports_dir) / "run_log.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, indent=2))
    log(f"[done]    {payload['seconds']}s, warehouse {payload['warehouse_bytes'] / 1024:.0f} KB")


# --------------------------------------------------------------------------- commands


def cmd_run(args: argparse.Namespace) -> int:
    cfg = Config.load(args.config)
    spark = build_spark(cfg)
    started = time.time()
    try:
        info = stage_ingest(cfg, spark)
        info.update(stage_silver(cfg, spark))
        report = stage_quality(cfg, spark)
        enforce(report, cfg.quality)
        info.update(stage_gold(cfg, spark))
        info.update(stage_report(cfg, spark, args.report_states))
        _write_run_log(cfg, started, info)
        return 0
    finally:
        spark.stop()


def cmd_stage(args: argparse.Namespace) -> int:
    cfg = Config.load(args.config)
    spark = build_spark(cfg)
    started = time.time()
    try:
        stage = getattr(args, "stage")
        if stage == "ingest":
            stage_ingest(cfg, spark)
        elif stage == "silver":
            stage_silver(cfg, spark)
        elif stage == "quality":
            report = stage_quality(cfg, spark)
            try:
                enforce(report, cfg.quality)
            except QualityGateError as exc:
                log(f"[quality] {exc}")
                return 1
        elif stage == "gold":
            stage_gold(cfg, spark)
        elif stage == "report":
            stage_report(cfg, spark, args.report_states)
        _write_run_log(cfg, started, {"stage": stage})
        return 0
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="agri_pipeline", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser("run", help="full pipeline in one session")
    run_p.add_argument("--config", default="config/local.yaml")
    run_p.add_argument("--report-states", type=int, default=8)
    run_p.set_defaults(func=cmd_run)

    for name, helptext in [
        ("ingest", "raw CSV -> bronze parquet"),
        ("silver", "bronze -> parsed, validated, de-duplicated silver"),
        ("quality", "run the quality gate over the silver table"),
        ("gold", "silver -> the four aggregate tables"),
        ("report", "gold -> CSVs and markdown reports"),
    ]:
        p = sub.add_parser(name, help=helptext)
        p.add_argument("--config", default="config/local.yaml")
        p.add_argument("--report-states", type=int, default=8)
        p.set_defaults(func=cmd_stage, stage=name)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
