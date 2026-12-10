"""
Task 1 - PySpark DataFrame implementation (local mode).

Input: taxi_1m.csv (also reused for Task 4 at 100k/500k/1m/2m row sizes).

Required computation: for every non-null PULocationID, compute
  (i) trip_count  = number of trips
  (ii) avg_fare    = average fare_amount
considering only rows where fare_amount is non-null and fare_amount >= 0.

Output columns: PULocationID, trip_count, avg_fare

Timing protocol: SparkSession is started before the timed region (not
included in timing). One unrecorded warm-up run, then 3 recorded runs, each
timed from submitting the read+filter+groupBy to full materialization via
.collect() - not just building the lazy DataFrame. Full result is
materialized every run; only a sample is printed.

Run: python spark/task1.py   (needs JAVA_HOME set - see README)
"""

# AI-ASSISTED: A2 (see ai/ai_usage.md)

import os
import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType,
    TimestampType,
)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from scripts.bench_utils import append_timing_row, input_mb, median, timed_runs  # noqa: E402

INPUT_PATH = os.path.join("data", "taxi_1m.csv")

TRIP_SCHEMA = StructType([
    StructField("VendorID", IntegerType()),
    StructField("tpep_pickup_datetime", TimestampType()),
    StructField("tpep_dropoff_datetime", TimestampType()),
    StructField("passenger_count", LongType()),
    StructField("trip_distance", DoubleType()),
    StructField("RatecodeID", LongType()),
    StructField("store_and_fwd_flag", StringType()),
    StructField("PULocationID", IntegerType()),
    StructField("DOLocationID", IntegerType()),
    StructField("payment_type", LongType()),
    StructField("fare_amount", DoubleType()),
    StructField("extra", DoubleType()),
    StructField("mta_tax", DoubleType()),
    StructField("tip_amount", DoubleType()),
    StructField("tolls_amount", DoubleType()),
    StructField("improvement_surcharge", DoubleType()),
    StructField("total_amount", DoubleType()),
    StructField("congestion_surcharge", DoubleType()),
    StructField("Airport_fee", DoubleType()),
    StructField("cbd_congestion_fee", DoubleType()),
])


def aggregate(spark, csv_path):
    """Build + fully materialize the Task 1 aggregation. Returns a list of Rows."""
    df = spark.read.csv(csv_path, header=True, schema=TRIP_SCHEMA)
    result = (
        df.filter(
            F.col("PULocationID").isNotNull()
            & F.col("fare_amount").isNotNull()
            & (F.col("fare_amount") >= 0)
        )
        .groupBy("PULocationID")
        .agg(
            F.count(F.lit(1)).alias("trip_count"),
            F.avg("fare_amount").alias("avg_fare"),
        )
    )
    return result.collect()


def main():
    spark = SparkSession.builder.appName("Task1").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import pyspark

    times, result = timed_runs(lambda: aggregate(spark, INPUT_PATH), warmup=1, measured=3)

    for i, t in enumerate(times, start=1):
        print(f"run {i}: {t:.4f}s")
    print(f"median: {median(times):.4f}s")
    for row in result[:5]:
        print(row)

    for i, t in enumerate(times, start=1):
        append_timing_row(
            system="spark", task="task1", condition="aggregation",
            dataset_rows=1_000_000, input_format="csv",
            input_mb_value=input_mb(INPUT_PATH), run_number=i, time_seconds=t,
            status="OK", tool_version=pyspark.__version__,
        )

    spark.stop()
    return result


if __name__ == "__main__":
    main()
