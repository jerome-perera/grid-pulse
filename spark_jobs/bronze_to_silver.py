"""
Bronze -> Silver transform for Grid Pulse.

Reads raw EIA-930 parquet landed by ingestion/eia_extract.py, types and
deduplicates it, flags any missing hours per balancing authority (a grid
data correctness issue that generic null checks won't catch), and writes
the result as Delta tables partitioned by year/month.

Run as a Databricks Job (Python task), triggered by the Airflow DAG via
DatabricksRunNowOperator.
"""
import sys

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BRONZE_PATH = sys.argv[1] if len(sys.argv) > 1 else "/Volumes/grid_pulse/bronze/eia930"
CATALOG_SCHEMA = "grid_pulse.silver"

spark = SparkSession.builder.appName("grid_pulse_bronze_to_silver").getOrCreate()


def load_and_clean(dataset_name: str, keys: list):
    df = spark.read.parquet(f"{BRONZE_PATH}/{dataset_name}")

    df = (
        df.withColumn("period", F.to_timestamp("period"))
        .withColumn("value", F.col("value").cast("double"))
        .dropDuplicates(keys)
        .withColumn("year", F.year("period"))
        .withColumn("month", F.month("period"))
    )
    return df


def flag_hourly_gaps(df, entity_col: str):
    """
    For each entity (balancing authority), compare the actual hourly
    timestamps present against the expected continuous hourly sequence
    between its min and max period. Anything missing gets logged as a
    gap record rather than silently dropped.
    """
    bounds = df.groupBy(entity_col).agg(
        F.min("period").alias("min_period"), F.max("period").alias("max_period")
    )
    expected = bounds.withColumn(
        "period", F.explode(F.sequence("min_period", "max_period", F.expr("interval 1 hour")))
    ).select(entity_col, "period")

    actual = df.select(entity_col, "period").distinct()

    gaps = expected.join(actual, on=[entity_col, "period"], how="left_anti")
    gap_count = gaps.count()
    if gap_count > 0:
        print(f"[bronze_to_silver] WARNING: {gap_count} missing hourly records detected")
        gaps.write.mode("overwrite").format("delta").saveAsTable(f"{CATALOG_SCHEMA}.dq_hourly_gaps")
    else:
        print("[bronze_to_silver] no hourly gaps detected")
    return gap_count


def upsert(df, table: str, keys: list):
    full = f"{CATALOG_SCHEMA}.{table}"
    if not spark.catalog.tableExists(full):
        df.write.format("delta").partitionBy("year", "month").saveAsTable(full)
        return
    cond = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)
    (DeltaTable.forName(spark, full).alias("t")
        .merge(df.alias("s"), cond)
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


SPECS = [
    ("region_data",        "region_hourly",       ["period", "respondent", "type"]),
    ("fuel_type_data",     "fuel_type_hourly",    ["period", "respondent", "fueltype"]),
    ("interchange_data",   "interchange_hourly",  ["period", "fromba", "toba"]),
]


def main():
    dfs = {}
    for src, table, keys in SPECS:
        dfs[table] = load_and_clean(src, keys)
        upsert(dfs[table], table, keys)
        print(f"[bronze_to_silver] upserted {table}")
    flag_hourly_gaps(dfs["region_hourly"], "respondent")


if __name__ == "__main__":
    main()
