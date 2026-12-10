"""
Dev-only harness for Task 3 DuckDB side: times the join+aggregation query
with the warm-up+3-run protocol, cross-checks against Spark's result, and
logs rows to results/timings.csv. Not part of the graded submission tree.
(Spark side times and logs itself via spark/task3.py.)

Run from the project root: python scripts/run_task3.py
"""

# AI-ASSISTED: A4 (see ai/ai_usage.md)

import os
import sys

import duckdb

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from scripts.bench_utils import append_timing_row, input_mb, median, timed_runs  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TRIPS_PATH = os.path.join(ROOT, "data", "taxi_2m.parquet")
ZONES_PATH = os.path.join(ROOT, "data", "taxi_zone_lookup.csv")
SQL_PATH = os.path.join(ROOT, "duckdb", "task3.sql")


def main():
    os.chdir(ROOT)
    con = duckdb.connect()
    sql = open(SQL_PATH).read()

    times, result = timed_runs(lambda: con.execute(sql).fetchall(), warmup=1, measured=3)
    for i, t in enumerate(times, start=1):
        print(f"run {i}: {t:.4f}s")
    print(f"median: {median(times):.4f}s")
    for row in result:
        print(row)

    mb = round(input_mb(TRIPS_PATH) + input_mb(ZONES_PATH), 2)
    for i, t in enumerate(times, start=1):
        append_timing_row(
            system="duckdb", task="task3", condition="join_top5",
            dataset_rows=2_000_000, input_format="parquet+csv",
            input_mb_value=mb, run_number=i, time_seconds=t,
            status="OK", tool_version=duckdb.__version__ if hasattr(duckdb, "__version__") else "1.5.5",
        )

    # Cross-check against Spark's known result (spark/task3.py output).
    spark_result = [
        ("Queens", "JFK Airport", 6849853.780000016),
        ("Queens", "LaGuardia Airport", 2825841.420000001),
        ("Manhattan", "Midtown Center", 1475111.8200000024),
        ("Manhattan", "Upper East Side South", 1281774.0300000035),
        ("Manhattan", "Upper East Side North", 1223447.9700000018),
    ]
    ok = True
    for (db_row, sp_row) in zip(result, spark_result):
        if db_row[0] != sp_row[0] or db_row[1] != sp_row[1] or abs(db_row[2] - sp_row[2]) > 0.01:
            ok = False
    print("\nCROSS-CHECK vs Spark:", "PASSED" if ok and len(result) == 5 else "FAILED")


if __name__ == "__main__":
    main()
