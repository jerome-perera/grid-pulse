"""
Extracts EIA-930 hourly grid operations data from the EIA v2 API and lands
it as bronze Parquet files, partitioned by year/month.

Datasets pulled (all part of EIA-930):
  - region-data        -> hourly demand by balancing authority
  - fuel-type-data      -> hourly generation by fuel type by balancing authority
  - interchange-data    -> hourly interchange between balancing authorities

Usage:
  python eia_extract.py --start 2026-06-01 --end 2026-06-02
  python eia_extract.py                       # defaults to yesterday (daily incremental)
"""
import argparse
import io
import os
from datetime import date, timedelta

import pandas as pd
import requests
from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv

load_dotenv()

EIA_API_KEY = os.environ["EIA_API_KEY"]
VOLUME_ROOT = os.environ.get("BRONZE_PATH", "/Volumes/grid_pulse/bronze/eia930")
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

def _client() -> WorkspaceClient:
    return WorkspaceClient(
        host=os.environ["DATABRICKS_HOST"],
        token=os.environ["DATABRICKS_AIRFLOW_TOKEN"],
    )

def _hour(s: str, end: bool = False) -> str:
    return s if "T" in s else f"{s}T{'23' if end else '00'}"

def fetch_dataset(route: str, start: str, end: str) -> pd.DataFrame:
    """Paginate through the EIA v2 API for a given date range and return all rows."""
    all_rows = []
    offset = 0
    while True:
        params = {
            "api_key": EIA_API_KEY,
            "frequency": "hourly",
            "data[0]": "value",
            "start": _hour(start),
            "end": _hour(end, end=True),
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


def write_bronze(df: pd.DataFrame, dataset_name: str, client: WorkspaceClient) -> None:
    """Write raw records to bronze, partitioned by year/month extracted from `period`."""
    if df.empty:
        print(f"[{dataset_name}] no rows returned for this window, skipping write")
        return

    df["period"] = pd.to_datetime(df["period"])
    df["value"] = pd.to_numeric(df["value"], errors="coerce").astype("float64")
    df["year"] = df["period"].dt.year
    df["month"] = df["period"].dt.month

    for (year, month), part in df.groupby(["year", "month"]):
        remote = (
            f"{VOLUME_ROOT}/{dataset_name}/year={year}/month={month:02d}/"
            f"part-{part['period'].min().date()}.parquet"
        )
        buf = io.BytesIO()
        part.drop(columns=["year", "month"]).to_parquet(buf, index=False)
        buf.seek(0)
        client.files.upload(file_path=remote, contents=buf, overwrite=True)
        print(f"[{dataset_name}] uploaded {len(part)} rows -> {remote}")


def main(start: str, end: str) -> None:
    client = _client()
    for name, cfg in DATASETS.items():
        print(f"Fetching {name} from {start} to {end}...")
        write_bronze(fetch_dataset(cfg["route"], start, end), name, client)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    yesterday = (date.today() - timedelta(days=1)).isoformat()
    parser.add_argument("--start", default=yesterday)
    parser.add_argument("--end", default=yesterday)
    args = parser.parse_args()
    main(args.start, args.end)
