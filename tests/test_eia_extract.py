import importlib.util
import io
import os
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest

os.environ.setdefault("EIA_API_KEY", "test-key")

ROOT = Path(__file__).resolve().parents[1]
SOURCE = next(p for p in ROOT.rglob("eia_extract.py") if ".venv" not in p.parts)
spec = importlib.util.spec_from_file_location("eia_extract", SOURCE)
eia = importlib.util.module_from_spec(spec)
spec.loader.exec_module(eia)


@pytest.mark.parametrize(
    "value, end, expected",
    [
        ("2026-06-01", False, "2026-06-01T00"),
        ("2026-06-01", True, "2026-06-01T23"),
        ("2026-06-01T05", True, "2026-06-01T05"),
    ],
)
def test_hour(value, end, expected):
    assert eia._hour(value, end=end) == expected


@pytest.mark.parametrize(
    "pages, offsets",
    [
        ([[1, 2], [3]], [0, 2]),  # short last page
        ([[1, 2], []], [0, 2]),  # exact multiple of the page size
    ],
)
def test_fetch_dataset_paginates(monkeypatch, pages, offsets):
    seen = []
    remaining = iter(pages)

    def fake_get(url, params, timeout):
        seen.append(params["offset"])
        response = MagicMock()
        rows = [{"value": v} for v in next(remaining)]
        response.json.return_value = {"response": {"data": rows}}
        return response

    monkeypatch.setattr(eia, "PAGE_SIZE", 2)
    monkeypatch.setattr(eia.requests, "get", fake_get)

    df = eia.fetch_dataset("region-data", "2026-06-01", "2026-06-01")

    assert seen == offsets
    assert len(df) == sum(len(page) for page in pages)


def test_write_bronze_partitions_by_month_and_casts_value():
    client = MagicMock()
    df = pd.DataFrame(
        {"period": ["2026-01-31T23", "2026-02-01T00"], "value": ["5", "bad"]}
    )

    eia.write_bronze(df, "region_data", client)

    calls = [c.kwargs for c in client.files.upload.call_args_list]
    assert "/year=2026/month=01/part-2026-01-31" in calls[0]["file_path"]
    assert "/year=2026/month=02/part-2026-02-01" in calls[1]["file_path"]

    parts = [pd.read_parquet(io.BytesIO(c["contents"].getvalue())) for c in calls]
    assert all(part["value"].dtype == "float64" for part in parts)
    assert parts[0]["value"].iloc[0] == 5.0
    assert pd.isna(parts[1]["value"].iloc[0])


def test_write_bronze_skips_empty_frame():
    client = MagicMock()

    eia.write_bronze(pd.DataFrame(), "region_data", client)

    client.files.upload.assert_not_called()