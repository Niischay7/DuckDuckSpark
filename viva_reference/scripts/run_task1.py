"""
Dev-only harness for Task 1: times DuckDB and mrjob (Spark times itself via
spark/task1.py), cross-checks all three result sets agree, and writes rows to
results/timings.csv. Not part of the graded submission tree (Section 16).

Run from the project root:
  source .venv/bin/activate
  export JAVA_HOME=... (see README)
  python scripts/run_task1.py
"""

# AI-ASSISTED: A1, A2 (see ai/ai_usage.md)

import json
import os
import subprocess
import sys

import duckdb

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from scripts.bench_utils import append_timing_row, input_mb, median, timed_runs  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV_PATH = os.path.join(ROOT, "data", "taxi_1m.csv")
SQL_PATH = os.path.join(ROOT, "duckdb", "task1.sql")
MRJOB_SCRIPT = os.path.join(ROOT, "mapreduce", "task1.py")


def run_duckdb():
    con = duckdb.connect()
    sql = open(SQL_PATH).read()

    def once():
        return con.execute(sql).fetchall()

    times, result = timed_runs(once, warmup=1, measured=3)
    con.close()
    return times, result


def run_mrjob():
    def once():
        proc = subprocess.run(
            [sys.executable, MRJOB_SCRIPT, CSV_PATH],
            capture_output=True, text=True, check=True,
        )
        rows = []
        for line in proc.stdout.splitlines():
            key_str, val_str = line.split("\t", 1)
            pu_location_id = int(key_str)
            trip_count, avg_fare = json.loads(val_str)
            rows.append((pu_location_id, trip_count, avg_fare))
        return rows

    return timed_runs(once, warmup=1, measured=3)


def as_map(rows, pu_idx=0, count_idx=1, avg_idx=2):
    return {r[pu_idx]: (r[count_idx], r[avg_idx]) for r in rows}


def cross_check(duckdb_rows, mrjob_rows, spark_rows):
    d = as_map(duckdb_rows)
    m = as_map(mrjob_rows)
    s = {row.PULocationID: (row.trip_count, row.avg_fare) for row in spark_rows}

    keys = set(d) | set(m) | set(s)
    mismatches = []
    for k in keys:
        if k not in d or k not in m or k not in s:
            mismatches.append((k, "missing in one system", d.get(k), m.get(k), s.get(k)))
            continue
        dc, da = d[k]
        mc, ma = m[k]
        sc, sa = s[k]
        if not (dc == mc == sc):
            mismatches.append((k, "trip_count mismatch", d[k], m[k], s[k]))
        elif not (abs(da - ma) < 1e-6 and abs(da - sa) < 1e-6):
            mismatches.append((k, "avg_fare mismatch", d[k], m[k], s[k]))

    if mismatches:
        print(f"CROSS-CHECK FAILED: {len(mismatches)} mismatches (showing up to 5)")
        for row in mismatches[:5]:
            print(" ", row)
    else:
        print(f"CROSS-CHECK PASSED: all {len(keys)} PULocationID groups agree across duckdb/mrjob/spark")


def main():
    print("Running DuckDB...")
    duckdb_times, duckdb_result = run_duckdb()
    for i, t in enumerate(duckdb_times, start=1):
        print(f"  run {i}: {t:.4f}s")
    print(f"  median: {median(duckdb_times):.4f}s")
    for i, t in enumerate(duckdb_times, start=1):
        append_timing_row(
            system="duckdb", task="task1", condition="aggregation",
            dataset_rows=1_000_000, input_format="csv",
            input_mb_value=input_mb(CSV_PATH), run_number=i, time_seconds=t,
            status="OK", tool_version=duckdb.__version__ if hasattr(duckdb, "__version__") else "1.5.5",
        )

    print("\nRunning mrjob (subprocess per run, includes process startup)...")
    mrjob_times, mrjob_result = run_mrjob()
    for i, t in enumerate(mrjob_times, start=1):
        print(f"  run {i}: {t:.4f}s")
    print(f"  median: {median(mrjob_times):.4f}s")
    import mrjob
    for i, t in enumerate(mrjob_times, start=1):
        append_timing_row(
            system="mapreduce", task="task1", condition="aggregation",
            dataset_rows=1_000_000, input_format="csv",
            input_mb_value=input_mb(CSV_PATH), run_number=i, time_seconds=t,
            status="OK", tool_version=mrjob.__version__,
        )

    print("\nRunning Spark (spark/task1.py, also logs its own timings.csv rows)...")
    spark_proc = subprocess.run(
        [sys.executable, os.path.join(ROOT, "spark", "task1.py")],
        capture_output=True, text=True, cwd=ROOT,
        env={**os.environ},
    )
    print(spark_proc.stdout)
    if spark_proc.returncode != 0:
        print("SPARK FAILED:", spark_proc.stderr[-2000:])
        return

    # Re-run Spark's aggregate() once in-process (untimed) just to get rows for cross-check.
    from pyspark.sql import SparkSession
    from spark.task1 import aggregate, INPUT_PATH as SPARK_INPUT
    spark = SparkSession.builder.appName("Task1CrossCheck").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark_result = aggregate(spark, SPARK_INPUT)
    spark.stop()

    print()
    cross_check(duckdb_result, mrjob_result, spark_result)


if __name__ == "__main__":
    main()
