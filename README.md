# Agmarknet mandi price pipeline

A PySpark batch pipeline that takes raw daily mandi price CSVs, cleans and validates them,
builds four aggregate tables, and writes both BI-ready CSVs and a written market report per
state-month.

It is the data-engineering half of a two-project pair: this pipeline produces the reports that
[`agri-market-rag`](https://github.com/VeekshithaAmireddy/agri-market-rag) answers questions over.

The domain is one I already worked in. My [Indian agricultural markets](https://github.com/VeekshithaAmireddy/Indian-Agriclutural-Markets)
notebook clusters mandi price data with k-means, hierarchical clustering and DBSCAN. This project
takes the same data and builds the pipeline that would have to feed that notebook in production.

## What it does

```
data/raw/*.csv
     |
     v
[ingest]   group files by header, read as strings, tag each row with its source file
     |
     v
[bronze]   parquet, one row per raw row, nothing changed
     |
     v
[silver]   parse dates and prices, validate, de-duplicate, add spread and month columns
     |            \
     |             `--> quarantine table with the failed rule names
     v
[quality]  eight checks; critical failures stop the run with a non-zero exit
     |
     v
[gold]     commodity_monthly, state_commodity_monthly, market_monthly, state_month_summary
     |
     v
[report]   CSVs for Power BI + one markdown report per state-month
```

## Quick start

Needs Python 3.9+ and **Java 11 or 17** (PySpark 3.5 does not run on Java 21).

```bash
pip install -r requirements.txt
python scripts/make_history.py --days 88     # writes the synthetic sample days (5 seconds)
PYTHONPATH=src python -m agri_pipeline.cli run --config config/local.yaml
PYTHONPATH=src python -m pytest -q           # 12 tests
```

Or with make: `make install && make sample && make run && make test`.

On a four-core laptop the full run over about 190,000 rows takes roughly a minute. Every stage can
also be run on its own (`ingest`, `silver`, `quality`, `gold`, `report`), because each one reads
the previous stage's parquet instead of holding everything in memory.

## Outputs

```
data/warehouse/bronze/prices/            raw rows as parquet
data/warehouse/silver/prices/            valid rows, partitioned by year and month
data/warehouse/silver/quarantine/        rejected rows with a dq_flags array of rule names
data/warehouse/gold/<table>/             the four aggregate tables
exports/*.csv                            the same tables as CSV, for Power BI or Excel
exports/quality_report.json              every check, its observed value and its expectation
exports/run_log.json                     row counts, date range, runtime, warehouse size
exports/reports/national_2019-04.md      one report per month, plus one per state-month
```

## The data

`data/raw/agmarknet_2019-03-04.csv` is a real extract: all 2,238 records Agmarknet published for
4 March 2019, covering 26 states, 326 markets and 156 commodities. It is the same snapshot my
clustering notebook uses.

`scripts/make_history.py` writes a synthetic follow-on history (default 88 days, March to May
2019) because one day of data leaves every month-on-month step with nothing to compare. It
re-prices the real snapshot with a seeded random walk, drops a share of rows each day, and
injects a small share of deliberately broken rows so the quarantine path has work to do. Every
file is named `agmarknet_synth_*.csv` and every synthetic row is generated, never real.

`scripts/fetch_live_snapshot.py` pulls today's snapshot from the data.gov.in resource so the
pipeline can be fed fresh data. The public demo key is rate limited; register a free key for the
full day.

Source: Agmarknet, Directorate of Marketing and Inspection, Ministry of Agriculture and Farmers
Welfare, Government of India. Published under the Government Open Data Licence - India (NDSAP),
which permits reuse with attribution.

## Design decisions worth asking about

**Schema by name, not by position.** Spark infers one schema from the first CSV it opens and
applies it to every other file by position. One feed that adds a `grade` column shifts every
value after it one place to the right, silently. `io_utils.group_by_header` reads each file's
header through Hadoop's filesystem API, groups files by header, and reads each group separately
before a `unionByName`. `tests/test_io.py` covers exactly that case.

**Invalid rows are quarantined, not dropped.** A row that fails validation goes to a quarantine
table with a `dq_flags` array naming every rule it broke (`max_below_min`,
`modal_outside_range`, `unparseable_date`, ...). Dropping them silently would hide a source
format change; keeping them in a table makes it a row count someone can look at.

**A quality gate with a real exit code.** Eight checks run after the silver step. Critical ones
(row count, duplicate keys, null keys, price ordering, state coverage) raise `QualityGateError`
and exit non-zero, so a scheduler stops the chain instead of publishing a report built on a
broken ingest. Warnings (future dates, quarantine rate) are reported and the run continues.

**De-duplication has a rule.** The natural key is state, district, market, commodity, variety,
grade and date. When the same market-day arrives twice, the later ingest wins. That is a policy
decision, written down in `cleaning.dedupe` rather than left to `dropDuplicates`.

**Broadcast join for the small lookup.** The commodity-to-category file is a few hundred rows, so
it is joined with `F.broadcast`. A commodity the lookup does not know lands in `other` instead of
disappearing.

**Window functions for month-on-month change.** `lag()` over a window partitioned by commodity
and ordered by year and month gives the previous month's average, and the percent change is
computed from it. Ordering on integer year and month columns rather than a date keeps the window
correct across a year boundary.

**Partitioned writes with dynamic overwrite.** Silver and gold are partitioned by year and month
with `spark.sql.sources.partitionOverwriteMode=dynamic`, so re-running one month does not rewrite
the whole table.

## Honest limits

- The sample is about 190,000 rows. Spark is not needed at that size; the point is the pattern,
  and the same code runs unchanged on a full multi-year archive or on Databricks.
- Single node, local mode. There is no cluster, no orchestration and no scheduler in the repo;
  the stage boundaries are where Airflow or Databricks jobs would sit.
- The synthetic history exists to exercise the trend steps. Only the 4 March 2019 file is real.
- Category mapping is a keyword lookup, not an official classification. Guar as a pulse and
  copra as an oilseed are defensible but arguable.
- No arrival volumes: this Agmarknet extract carries prices only, so nothing here is weighted by
  how much actually traded.
