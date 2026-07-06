# Architecture

## Diagram

```mermaid
flowchart TD
    A[EIA-930 API<br/>hourly grid data, 70+ balancing authorities] -->|daily incremental pull| B[Airflow DAG<br/>grid_pulse_daily]
    B --> C[Bronze<br/>Delta Lake, raw JSON→Parquet<br/>partitioned by year/month]
    C -->|Databricks Job: PySpark| D[Silver<br/>typed, deduped, gap-checked<br/>hourly facts]
    D -->|dbt build + test| E[Gold<br/>star schema]
    E --> F[fact_grid_hourly]
    E --> G[dim_balancing_authority]
    E --> H[dim_date]
    E --> I[dim_fuel_type]
    E --> J[mart_regional_reserve_margin]
    E --> K[mart_renewable_penetration]
    F -.dbt tests: not_null, unique, relationships, custom gap check.-> L[CI: GitHub Actions]
```

## Design decisions and why

**Why Airflow instead of Databricks Workflows?**
Databricks Workflows are fine, but they're locked to Databricks. Airflow is
the orchestrator most large tech companies actually run in production, and
using it here (rather than the tool's own built-in scheduler) demonstrates
the more broadly transferable skill.

**Why partition Bronze by year/month?**
This mirrors a production pattern: partitioning a 71M-row staging table by
year/month through ForEach-loop-driven parquet writes cut a real pipeline's
runtime from ~17 hours to ~3 hours (an 82% reduction) by letting downstream
jobs prune partitions instead of scanning the full table. Grid Pulse applies
the same partitioning strategy here, at a smaller scale, for the same reason.

**Why dbt for Silver→Gold instead of doing it all in PySpark?**
PySpark handles the bronze→silver work because it's dealing with semi
-structured API responses and needs Spark's distributed processing. Once
the data is tabular and typed (silver), dbt is the better tool for
modeling the star schema — SQL-based, testable, version-controlled,
self-documenting, and it's the tool most analytics/data teams expect a
data engineer to already know.

**Why the custom hourly-gap test?**
Generic `not_null` tests catch missing values within a row. They don't
catch a missing row entirely — e.g., a balancing authority skipping an
hour because of an API hiccup. For time-series grid data, a gap is a
correctness bug that a standard test suite won't surface. This test
generates the expected hourly sequence per balancing authority and
anti-joins against what's actually in the table.

**What's deliberately out of scope (for now)**
- **Streaming (Kafka/Flink)** — EIA-930 itself is hourly-batch data at the
  source; layering real-time streaming on top would demonstrate the tool,
  not solve a real problem here. If a future phase adds a lower-latency
  source, streaming would be added then.
- **AWS/GCP-native services (S3, Lambda, BigQuery, etc.)** — kept out
  intentionally to stay cloud-agnostic. Databricks Free Edition runs on
  a hyperscaler backend, but the project code never depends on
  provider-specific APIs.
