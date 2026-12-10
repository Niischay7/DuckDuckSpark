"""
Task 4 - scaling experiment: repeats the Task 1 aggregation on CSV at
100k/500k/1m/2m rows across all three systems. Dev-only harness (not part of
the graded submission tree) - reuses mapreduce/task1.py, spark/task1.py's
aggregate(), and the same DuckDB query as duckdb/task1.sql, since Task 4 is
explicitly "repeat Task 1's computation at four sizes," not a separate
implementation.

1 warm-up + 3 measured runs per system/dataset pair, each run individually
capped at 900s (TIMEOUT_900 if exceeded, combination not repeated further).
SparkSession and DuckDB connection are each started once, before the whole
sweep (not per dataset), per the timing protocol.

Run from the project root: python scripts/run_task4.py
"""

# AI-ASSISTED: A5 (see ai/ai_usage.md)

import json
import os
import subprocess
import sys

import duckdb

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from scripts.bench_utils import input_mb, timed_runs_with_timeout_logging  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MRJOB_SCRIPT = os.path.join(ROOT, "mapreduce", "task1.py")

DATASETS = [
    (100_000, os.path.join(ROOT, "data", "taxi_100k.csv")),
    (500_000, os.path.join(ROOT, "data", "taxi_500k.csv")),
    (1_000_000, os.path.join(ROOT, "data", "taxi_1m.csv")),
    (2_000_000, os.path.join(ROOT, "data", "taxi_2m.csv")),
]

DUCKDB_QUERY_TEMPLATE = """
SELECT PULocationID, COUNT(*) AS trip_count, AVG(fare_amount) AS avg_fare
FROM read_csv('{path}', HEADER = TRUE)
WHERE PULocationID IS NOT NULL AND fare_amount IS NOT NULL AND fare_amount >= 0
GROUP BY PULocationID
"""


def mrjob_once(csv_path):
    proc = subprocess.run(
        [sys.executable, MRJOB_SCRIPT, csv_path],
        capture_output=True, text=True, check=True, timeout=900,
    )
    return proc.stdout


def main():
    import mrjob
    import pyspark

    os.chdir(ROOT)
    from pyspark.sql import SparkSession
    from spark.task1 import aggregate as spark_aggregate

    spark = SparkSession.builder.appName("Task4Scaling").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    con = duckdb.connect()

    summary = {}

    for dataset_rows, csv_path in DATASETS:
        mb = input_mb(csv_path)
        print(f"\n=== {dataset_rows:,} rows ({csv_path}) ===")

        print("DuckDB:")
        query = DUCKDB_QUERY_TEMPLATE.format(path=os.path.relpath(csv_path, ROOT))
        times = timed_runs_with_timeout_logging(
            lambda q=query: con.execute(q).fetchall(),
            system="duckdb", task="task4", condition="aggregation",
            dataset_rows=dataset_rows, input_format="csv", input_mb_value=mb,
            tool_version=duckdb.__version__ if hasattr(duckdb, "__version__") else "1.5.5",
        )
        print(" ", [round(t, 4) for t in times])
        summary[("duckdb", dataset_rows)] = times

        print("Spark:")
        times = timed_runs_with_timeout_logging(
            lambda p=csv_path: spark_aggregate(spark, p),
            system="spark", task="task4", condition="aggregation",
            dataset_rows=dataset_rows, input_format="csv", input_mb_value=mb,
            tool_version=pyspark.__version__,
        )
        print(" ", [round(t, 4) for t in times])
        summary[("spark", dataset_rows)] = times

        print("MapReduce (mrjob, subprocess per run):")
        times = timed_runs_with_timeout_logging(
            lambda p=csv_path: mrjob_once(p),
            system="mapreduce", task="task4", condition="aggregation",
            dataset_rows=dataset_rows, input_format="csv", input_mb_value=mb,
            tool_version=mrjob.__version__,
        )
        print(" ", [round(t, 4) for t in times])
        summary[("mapreduce", dataset_rows)] = times

    con.close()
    spark.stop()

    print("\n=== Summary (median seconds) ===")
    import statistics
    for system in ("duckdb", "spark", "mapreduce"):
        row = [system]
        for dataset_rows, _ in DATASETS:
            times = summary[(system, dataset_rows)]
            row.append(f"{statistics.median(times):.4f}" if times else "TIMEOUT")
        print("  ", row)


if __name__ == "__main__":
    main()
