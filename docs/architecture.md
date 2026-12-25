# Architecture

## Diagram

```mermaid
flowchart TD
    A[EIA-930 API<br/>hourly grid data] -->|daily incremental pull| B[Airflow DAG<br/>grid_pulse_daily]
    B --> C[Bronze<br/>Parquet in a Databricks volume<br/>partitioned by year/month]
    C -->|Databricks Job: PySpark| D[Silver<br/>typed, deduplicated Delta tables]
    D -->|dbt build + test| E[Gold<br/>star schema and marts]
    E --> F[fact_grid_hourly]
    E --> G[dim_balancing_authority]
    E --> H[dim_date]
    E --> I[dim_fuel_type]
    E --> J[mart_regional_reserve_margin]
    E --> K[mart_renewable_penetration]
```

## Design decisions

### Airflow for orchestration
Databricks Workflows would work, but Airflow keeps orchestration independent
of the compute platform. It coordinates the API extract, the Databricks job
and the dbt build in one DAG.

### Local scheduling with a rolling window
Airflow runs locally to avoid paying for an always-on host. Each daily run
re-pulls the last five days, which covers short outages and late-arriving
data. MERGE upserts make the overlap safe.

### PySpark for Bronze to Silver, dbt for Silver to Gold
PySpark handles typing and MERGE upserts on the raw files. Once the data is
tabular, dbt is a better fit for the star schema: SQL-based, testable and
version-controlled.

### A custom hourly-gap test
`not_null` tests catch missing values, but not missing rows.
`assert_no_hourly_gaps` checks for skipped hours per balancing authority.

It fails the build only for gaps in the last 7 days. Older gaps exist (e.g.
WWA, BHBA, SWPW, GVL, SCEG), and those checked against the EIA API were source
outages. The trade-off is that an older gap caused by the pipeline itself
would not be caught, so history needs a separate check after backfills.

### Zero demand is treated as missing
Some balancing authorities report hours of zero demand, which isn't plausible
for an operating grid. `fact_grid_hourly` treats these as missing so they
don't distort metrics such as reserve margin.

## Out of scope for now
- **Streaming (Kafka/Flink):** the source publishes hourly data, so batch fits.
- **Cloud-specific services (S3, Lambda, BigQuery):** left out to keep the
  project portable.