"""
Extracts EIA-930 hourly grid operations data from the EIA v2 API and lands
it as bronze Parquet files, partitioned by year/month (same partitioning
pattern used to cut a 71M-row production pipeline's runtime by 82% via
partition pruning).

Datasets pulled (all part of EIA-930):
  - region-data        -> hourly demand by balancing authority
  - fuel-type-data      -> hourly generation by fuel type by balancing authority
  - interchange-data    -> hourly interchange between balancing authorities

Usage:
  python eia_extract.py --start 2026-06-01 --end 2026-06-02
  python eia_extract.py                       # defaults to yesterday (daily incremental)
"""
import argparse
import os
from datetime import date, timedelta

import pandas as pd
import requests
from dotenv import load_dotenv

load_dotenv()

EIA_API_KEY = os.environ["EIA_API_KEY"]
BRONZE_PATH = os.environ.get("BRONZE_PATH", "./data/bronze")
BASE_URL = "https://api.eia.gov/v2/electricity/rto"
PAGE_SIZE = 5000

DATASETS = {
    "region_data": {
        "route": "region-data",
        "facets": {},
        "data_cols": ["value"],
    },
    "fuel_type_data": {
        "route": "fuel-type-data",
        "facets": {},
        "data_cols": ["value"],
    },
    "interchange_data": {
        "route": "interchange-data",
        "facets": {},
        "data_cols": ["value"],
    },
}


def fetch_dataset(route: str, start: str, end: str) -> pd.DataFrame:
    """Paginate through the EIA v2 API for a given date range and return all rows."""
    all_rows = []
    offset = 0
    while True:
        params = {
            "api_key": EIA_API_KEY,
            "frequency": "hourly",
            "data[0]": "value",
            "start": start,
            "end": end,
            "offset": offset,
            "length": PAGE_SIZE,
            "sort[0][column]": "period",
            "sort[0][direction]": "asc",
        }
        resp = requests.get(f"{BASE_URL}/{route}/data/", params=params, timeout=60)
        resp.raise_for_status()
        payload = resp.json()["response"]
        rows = payload.get("data", [])
        if not rows:
            break
        all_rows.extend(rows)
        offset += PAGE_SIZE
        if len(rows) < PAGE_SIZE:
            break
    return pd.DataFrame(all_rows)


def write_bronze(df: pd.DataFrame, dataset_name: str) -> None:
    """Write raw records to bronze, partitioned by year/month extracted from `period`."""
    if df.empty:
        print(f"[{dataset_name}] no rows returned for this window, skipping write")
        return

    df["period"] = pd.to_datetime(df["period"])
    df["year"] = df["period"].dt.year
    df["month"] = df["period"].dt.month

    for (year, month), partition_df in df.groupby(["year", "month"]):
        partition_dir = os.path.join(
            BRONZE_PATH, dataset_name, f"year={year}", f"month={month:02d}"
        )
        os.makedirs(partition_dir, exist_ok=True)
        out_path = os.path.join(
            partition_dir, f"part-{partition_df['period'].min().date()}.parquet"
        )
        partition_df.drop(columns=["year", "month"]).to_parquet(out_path, index=False)
        print(f"[{dataset_name}] wrote {len(partition_df)} rows -> {out_path}")


def main(start: str, end: str) -> None:
    for name, cfg in DATASETS.items():
        print(f"Fetching {name} from {start} to {end}...")
        df = fetch_dataset(cfg["route"], start, end)
        write_bronze(df, name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    yesterday = (date.today() - timedelta(days=1)).isoformat()
    parser.add_argument("--start", default=yesterday)
    parser.add_argument("--end", default=yesterday)
    args = parser.parse_args()
    main(args.start, args.end)
