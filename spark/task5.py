"""
Task 5 - Repeated work on the same data (Spark side).

Input: data/taxi_1m.parquet
Query: same aggregation as Task 1 (per PULocationID: trip_count, avg_fare;
fare_amount non-null and >= 0), applied to an already-loaded DataFrame
rather than re-reading a CSV, since Task 5 studies repeated execution on
the same materialized/cached data, not the read itself.

1. Uncached: the Parquet DataFrame is defined once (no cache/persist), then
   the aggregation is run 5 times. Because nothing is cached, each run
   re-triggers the full lineage (including the Parquet scan) from scratch -
   that's the point of the comparison.
2. Cached: .cache() the DataFrame, force it to materialize with .count()
   (timed separately, NOT one of the 5 query runtimes - logged as
   task=task5, condition=spark_cache_build, run_number=0), then run the
   same aggregation 5 times.

The SparkSession is not restarted between or within conditions.

Run: python spark/task5.py   (needs JAVA_HOME set - see README)
"""

# AI-ASSISTED: A6 (see ai/ai_usage.md)

import os
import sys

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from scripts.bench_utils import append_timing_row, input_mb, median  # noqa: E402

INPUT_PATH = os.path.join("data", "taxi_1m.parquet")


def aggregate(df):
    return (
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
        .collect()
    )


def timed(fn):
    import time
    start = time.perf_counter()
    result = fn()
    return time.perf_counter() - start, result


def main():
    spark = SparkSession.builder.appName("Task5").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import pyspark

    mb = input_mb(INPUT_PATH)
    tool_version = pyspark.__version__

    # --- Condition 1: uncached ---
    print("=== Uncached ===")
    df_uncached = spark.read.parquet(INPUT_PATH)
    uncached_times = []
    for i in range(1, 6):
        elapsed, result = timed(lambda: aggregate(df_uncached))
        uncached_times.append(elapsed)
        print(f"run {i}: {elapsed:.4f}s")
        append_timing_row(
            system="spark", task="task5", condition="uncached",
            dataset_rows=1_000_000, input_format="parquet",
            input_mb_value=mb, run_number=i, time_seconds=elapsed,
            status="OK", tool_version=tool_version,
        )
    print(f"median: {median(uncached_times):.4f}s")

    # --- Condition 2: cached ---
    print("\n=== Cached ===")
    df_cached = spark.read.parquet(INPUT_PATH).cache()
    build_elapsed, _ = timed(df_cached.count)
    print(f"cache build (.count()): {build_elapsed:.4f}s")
    append_timing_row(
        system="spark", task="task5", condition="spark_cache_build",
        dataset_rows=1_000_000, input_format="parquet",
        input_mb_value=mb, run_number=0, time_seconds=build_elapsed,
        status="OK", tool_version=tool_version,
    )

    cached_times = []
    for i in range(1, 6):
        elapsed, result = timed(lambda: aggregate(df_cached))
        cached_times.append(elapsed)
        print(f"run {i}: {elapsed:.4f}s")
        append_timing_row(
            system="spark", task="task5", condition="cached",
            dataset_rows=1_000_000, input_format="parquet",
            input_mb_value=mb, run_number=i, time_seconds=elapsed,
            status="OK", tool_version=tool_version,
        )
    print(f"median: {median(cached_times):.4f}s")

    spark.stop()


if __name__ == "__main__":
    main()
