# Grid Pulse

A production-style medallion data pipeline that ingests live U.S. electric grid
operations data and models regional supply/demand risk — the kind of signal
that matters as data center power demand strains specific grid regions.

**Stack:** Apache Airflow · PySpark · dbt · Delta Lake on Databricks (Free Edition)

This is not a static-CSV portfolio project. The pipeline pulls live hourly data
from the U.S. Energy Information Administration's EIA-930 API on a daily
schedule, so the dataset keeps growing on its own after the initial backfill.

## Why this project exists

Most data engineering portfolio projects process a Kaggle CSV once and stop.
Grid Pulse is built to operate the same way as a corporate team's pipeline: incremental 
loads, automated data quality tests, CI on every pull request, and a documented,
queryable gold layer using the same medallion pattern used in production data
platforms, applied here to a public dataset with a real operational story
(grid reliability and regional power capacity).

## Data source

[EIA-930](https://www.eia.gov/electricity/gridmonitor/about) — hourly
demand, generation by fuel type, and interchange data for 70+ U.S. balancing
authorities, published by the U.S. Energy Information Administration via a
free public API. Sign up for a free API key at
[eia.gov/opendata](https://www.eia.gov/opendata/register.php).

## Architecture

See [docs/architecture.md](docs/architecture.md) for the full diagram. Summary:

```
EIA-930 API
    │
    ▼
[Airflow] daily incremental extract ──► Bronze (Delta, raw JSON→Parquet, partitioned by year/month)
                                              │
                                              ▼  PySpark (Databricks Job)
                                          Silver (typed, deduped, gap-checked hourly facts)
                                              │
                                              ▼  dbt build + test
                                          Gold (star schema: fact_grid_hourly + dims + marts)
```

- **Bronze** — raw API responses landed as-is, partitioned by year/month
  (see [docs/architecture.md](docs/architecture.md) for the writeup).
- **Silver** — cleaned, typed, deduplicated hourly facts per balancing
  authority, with a custom check for missing hours (grid data should have
  no gaps — this is a domain-specific quality rule, not a generic null check).
- **Gold** — a dbt-modeled star schema (`fact_grid_hourly`,
  `dim_balancing_authority`, `dim_date`, `dim_fuel_type`) plus business
  marts for regional reserve margin and renewable penetration.

## Design Decisions
The hourly gap test is limited to recent data, and zero demand is treated as 
missing. See [the reasoning and trade-offs](docs/architecture.md).

## Repo layout

```
grid-pulse/
├── dags/                 Airflow DAG (daily orchestration)
├── ingestion/            EIA-930 API extraction (bronze landing)
├── spark_jobs/           PySpark bronze → silver transforms
├── dbt/grid_pulse/       dbt project (silver → gold, tests, docs)
├── .github/workflows/    CI: lint + dbt test on every PR
└── docs/                 Architecture diagram and design notes
```

## Local setup

1. **EIA API key** — free, instant: https://www.eia.gov/opendata/register.php
2. **Databricks Free Edition workspace** — free, no credit card:
   https://www.databricks.com/learn/free-edition
   - Generate a personal access token under *Settings → Developer*
   - Create a SQL warehouse (serverless, free tier) for dbt to connect to
3. Copy `.env.example` to `.env` and fill in your credentials
4. Start Airflow locally:
   ```
   docker compose up airflow-init
   docker compose up
   ```
5. Install dbt and point it at your Databricks warehouse using
   `dbt/grid_pulse/profiles.yml.example` as a template
6. Trigger the `grid_pulse_daily` DAG from the Airflow UI (http://localhost:8080)
   for an initial backfill, then let it run on its daily schedule

## Data quality

dbt tests enforce `not_null`, `unique`, and referential integrity on every
gold model, plus a custom singular test
(`tests/assert_no_hourly_gaps.sql`) that fails the build if any balancing
authority is missing an hour of data. This is the kind of domain-specific 
check that matters more than generic null checks for time-series grid data.

## CI/CD

Every pull request runs lint checks and `dbt build --select state:modified+`
against a dev schema via GitHub Actions
(see `.github/workflows/ci.yml`), so broken models are caught before merge.

## Status

Phase 1 (this repo): ingestion, medallion pipeline, orchestration, testing, CI.
Phase 2 (planned): published dbt docs site, a lightweight dashboard on the
gold layer, and a RAG agent (SQL + vector search tools) built on top of this
gold layer as a companion project.
