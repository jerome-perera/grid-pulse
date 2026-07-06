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

from pyspark.sql import SparkSession, functions as F, Window

BRONZE_PATH = sys.argv[1] if len(sys.argv) > 1 else "/Volumes/grid_pulse/bronze"
SILVER_PATH = sys.argv[2] if len(sys.argv) > 2 else "/Volumes/grid_pulse/silver"

spark = SparkSession.builder.appName("grid_pulse_bronze_to_silver").getOrCreate()


def load_and_clean(dataset_name: str, entity_col: str):
    df = spark.read.parquet(f"{BRONZE_PATH}/{dataset_name}")

    df = (
        df.withColumn("period", F.to_timestamp("period"))
        .withColumn("value", F.col("value").cast("double"))
        .dropDuplicates(["period", entity_col] + ([] if "type" not in df.columns else ["type"]))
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
        gaps.write.mode("overwrite").format("delta").save(f"{SILVER_PATH}/_data_quality/hourly_gaps")
    else:
        print("[bronze_to_silver] no hourly gaps detected")
    return gap_count


def main():
    region = load_and_clean("region_data", "respondent")
    fuel = load_and_clean("fuel_type_data", "respondent")
    interchange = load_and_clean("interchange_data", "fromba")

    flag_hourly_gaps(region, "respondent")

    for name, df in [
        ("region_hourly", region),
        ("fuel_type_hourly", fuel),
        ("interchange_hourly", interchange),
    ]:
        (
            df.write.mode("append")
            .format("delta")
            .partitionBy("year", "month")
            .option("mergeSchema", "true")
            .save(f"{SILVER_PATH}/{name}")
        )
        print(f"[bronze_to_silver] wrote silver table: {name}")


if __name__ == "__main__":
    main()
