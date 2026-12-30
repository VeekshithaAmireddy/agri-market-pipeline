"""Pull today's Agmarknet mandi snapshot from data.gov.in into data/raw/live/.

The resource is the Ministry of Agriculture's "Current Daily Price of Various
Commodities from Various Markets (Mandi)" feed. It only serves the current day,
so this script is how you keep the pipeline fed with fresh data: run it on a
schedule and let the pipeline pick the files up.

The public demo API key below is rate limited and returns a sample of rows.
Register a free key at https://data.gov.in and pass it with --api-key or the
DATA_GOV_IN_KEY environment variable to get the full day.

    python scripts/fetch_live_snapshot.py --out data/raw/live
"""
from __future__ import annotations

import argparse
import csv
import os
from datetime import date
from pathlib import Path

import requests

RESOURCE = "9ef84268-d588-465a-a308-a864a43d0070"
DEMO_KEY = "579b464db66ec23bdd000001cdd3946e44ce4aad7209ff7b23ac571b"
COLUMNS = ["state", "district", "market", "commodity", "variety", "grade",
           "arrival_date", "min_price", "max_price", "modal_price"]


def fetch(api_key: str, page_size: int = 100, max_pages: int = 200) -> list[dict]:
    records: list[dict] = []
    for page in range(max_pages):
        response = requests.get(
            f"https://api.data.gov.in/resource/{RESOURCE}",
            params={"api-key": api_key, "format": "json", "limit": page_size,
                    "offset": page * page_size},
            timeout=30,
        )
        response.raise_for_status()
        batch = response.json().get("records", [])
        if not batch:
            break
        records.extend(batch)
        if len(batch) < page_size:
            break
    return records


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-key", default=os.environ.get("DATA_GOV_IN_KEY", DEMO_KEY))
    parser.add_argument("--out", default="data/raw/live")
    args = parser.parse_args()

    records = fetch(args.api_key)
    if not records:
        raise SystemExit("no records returned - check the API key and the resource id")

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = records[0].get("arrival_date", date.today().strftime("%d/%m/%Y")).replace("/", "-")
    path = out_dir / f"agmarknet_live_{stamp}.csv"
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for record in records:
            writer.writerow({c: record.get(c, "") for c in COLUMNS})
    print(f"wrote {len(records)} rows to {path}")


if __name__ == "__main__":
    main()
