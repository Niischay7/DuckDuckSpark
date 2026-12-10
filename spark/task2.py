"""
Task 2 - Parquet filtering and projection (Spark).

Input: data/taxi_2m.parquet
Fixed filter: PULocationID = 161 AND fare_amount > 30.00 (6,735 matching rows)

Query A: return all columns for matching rows.
Query B: return only tpep_pickup_datetime, tpep_dropoff_datetime,
         trip_distance, fare_amount for matching rows.

Each query is fully materialized via .collect() during timing (not just
.count()), so the comparison reflects actually reading column values, not
only counting rows - only a small sample is printed after timing.
One warm-up + 3 measured runs per query. df.explain(mode="formatted") for
both queries is written to spark/task2_explain.txt.

Run: python spark/task2.py   (needs JAVA_HOME set - see README)
"""

# AI-ASSISTED: A3 (see ai/ai_usage.md)

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from scripts.bench_utils import append_timing_row, input_mb, median, timed_runs  # noqa: E402

INPUT_PATH = os.path.join("data", "taxi_2m.parquet")
EXPLAIN_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "task2_explain.txt")


def query_a(spark):
    df = spark.read.parquet(INPUT_PATH)
    return df.filter((col("PULocationID") == 161) & (col("fare_amount") > 30.00))


def query_b(spark):
    df = spark.read.parquet(INPUT_PATH)
    return (
        df.filter((col("PULocationID") == 161) & (col("fare_amount") > 30.00))
        .select("tpep_pickup_datetime", "tpep_dropoff_datetime", "trip_distance", "fare_amount")
    )


def main():
    spark = SparkSession.builder.appName("Task2").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import pyspark

    mb = input_mb(INPUT_PATH)

    # df.explain(mode=...) prints to stdout rather than returning a string,
    # so capture it via redirection.
    import io
    from contextlib import redirect_stdout

    with open(EXPLAIN_PATH, "w") as f:
        for label, builder in (("Query A (all columns)", query_a), ("Query B (4 columns)", query_b)):
            f.write(f"===== {label} =====\n")
            buf = io.StringIO()
            with redirect_stdout(buf):
                builder(spark).explain(mode="formatted")
            f.write(buf.getvalue())
            f.write("\n")

    print(f"Wrote {EXPLAIN_PATH}")

    for label, condition, builder in (
        ("Query A (all columns)", "query_a", query_a),
        ("Query B (4 columns)", "query_b", query_b),
    ):
        print(f"\n--- {label} ---")
        times, result = timed_runs(lambda: builder(spark).collect(), warmup=1, measured=3)
        for i, t in enumerate(times, start=1):
            print(f"run {i}: {t:.4f}s")
        print(f"median: {median(times):.4f}s, rows: {len(result)}")
        for row in result[:3]:
            print(row)

        for i, t in enumerate(times, start=1):
            append_timing_row(
                system="spark", task="task2", condition=condition,
                dataset_rows=2_000_000, input_format="parquet",
                input_mb_value=mb, run_number=i, time_seconds=t,
                status="OK", tool_version=pyspark.__version__,
            )

    spark.stop()


if __name__ == "__main__":
    main()
