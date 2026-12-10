"""
Dev-only harness for Task 5 DuckDB side: opens one DuckDB connection, runs
duckdb/task5.sql's query 5 times without restarting the connection, records
all 5 runtimes to results/timings.csv. Not part of the graded submission
tree. (Spark side times and logs itself via spark/task5.py.)

Run from the project root: python scripts/run_task5.py
"""

# AI-ASSISTED: A6 (see ai/ai_usage.md)

import os
import sys
import time

import duckdb

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from scripts.bench_utils import append_timing_row, input_mb, median  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PARQUET_PATH = os.path.join(ROOT, "data", "taxi_1m.parquet")
SQL_PATH = os.path.join(ROOT, "duckdb", "task5.sql")


def main():
    os.chdir(ROOT)
    con = duckdb.connect()
    sql = open(SQL_PATH).read()
    mb = input_mb(PARQUET_PATH)
    tool_version = duckdb.__version__ if hasattr(duckdb, "__version__") else "1.5.5"

    times = []
    for i in range(1, 6):
        start = time.perf_counter()
        result = con.execute(sql).fetchall()
        elapsed = time.perf_counter() - start
        times.append(elapsed)
        print(f"run {i}: {elapsed:.4f}s (rows: {len(result)})")
        append_timing_row(
            system="duckdb", task="task5", condition="repeated_query",
            dataset_rows=1_000_000, input_format="parquet",
            input_mb_value=mb, run_number=i, time_seconds=elapsed,
            status="OK", tool_version=tool_version,
        )
    print(f"median: {median(times):.4f}s")
    con.close()


if __name__ == "__main__":
    main()
