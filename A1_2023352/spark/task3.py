"""
Task 3 - Join with the taxi-zone lookup (Spark).

Inputs: data/taxi_2m.parquet, data/taxi_zone_lookup.csv

Required computation: join PULocationID with LocationID, keep rows with
fare_amount >= 0, compute total fare_amount per Borough + Zone, return the
top 5 pickup zones by total fare revenue (ties broken by Zone name ascending).

Output columns: Borough, Zone, total_fare

One warm-up + 3 measured runs. The physical plan is inspected (not forced)
for broadcast-join evidence - printed to stdout and saved to
spark/task3_explain.txt for reference; findings go in observations.pdf, not
graded from the explain file itself (only Task 2's explain files are
required by Section 16).

Run: python spark/task3.py   (needs JAVA_HOME set - see README)
"""

# AI-ASSISTED: A4 (see ai/ai_usage.md)

import io
import os
import sys
from contextlib import redirect_stdout

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from scripts.bench_utils import append_timing_row, input_mb, median, timed_runs  # noqa: E402

TRIPS_PATH = os.path.join("data", "taxi_2m.parquet")
ZONES_PATH = os.path.join("data", "taxi_zone_lookup.csv")
EXPLAIN_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "task3_explain.txt")


def build(spark):
    trips = spark.read.parquet(TRIPS_PATH)
    zones = spark.read.csv(ZONES_PATH, header=True, inferSchema=True)
    joined = trips.filter(col("fare_amount") >= 0).join(
        zones, trips.PULocationID == zones.LocationID, "inner"
    )
    return (
        joined.groupBy("Borough", "Zone")
        .agg(spark_sum("fare_amount").alias("total_fare"))
        .orderBy(col("total_fare").desc(), col("Zone").asc())
        .limit(5)
    )


def main():
    spark = SparkSession.builder.appName("Task3").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import pyspark

    buf = io.StringIO()
    with redirect_stdout(buf):
        build(spark).explain(mode="formatted")
    plan_text = buf.getvalue()
    with open(EXPLAIN_PATH, "w") as f:
        f.write(plan_text)
    print(f"Wrote {EXPLAIN_PATH}")
    print("Broadcast join present in plan:", "BroadcastHashJoin" in plan_text or "BroadcastExchange" in plan_text)

    mb = input_mb(TRIPS_PATH) + input_mb(ZONES_PATH)
    times, result = timed_runs(lambda: build(spark).collect(), warmup=1, measured=3)
    for i, t in enumerate(times, start=1):
        print(f"run {i}: {t:.4f}s")
    print(f"median: {median(times):.4f}s")
    for row in result:
        print(row)

    for i, t in enumerate(times, start=1):
        append_timing_row(
            system="spark", task="task3", condition="join_top5",
            dataset_rows=2_000_000, input_format="parquet+csv",
            input_mb_value=round(mb, 2), run_number=i, time_seconds=t,
            status="OK", tool_version=pyspark.__version__,
        )

    spark.stop()


if __name__ == "__main__":
    main()
