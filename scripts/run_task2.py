"""
Dev-only harness for Task 2 DuckDB side: times Query A / Query B with the
warm-up+3-run protocol, writes duckdb/task2_explain.txt, and logs rows to
results/timings.csv. Not part of the graded submission tree (Section 16).
(Spark side times and logs itself via spark/task2.py.)

Run from the project root: python scripts/run_task2.py
"""

# AI-ASSISTED: A3 (see ai/ai_usage.md)

import os
import sys

import duckdb

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from scripts.bench_utils import append_timing_row, input_mb, median, timed_runs  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PARQUET_PATH = os.path.join(ROOT, "data", "taxi_2m.parquet")
EXPLAIN_PATH = os.path.join(ROOT, "duckdb", "task2_explain.txt")

QUERY_A = """
SELECT *
FROM read_parquet('data/taxi_2m.parquet')
WHERE PULocationID = 161 AND fare_amount > 30.00
"""

QUERY_B = """
SELECT tpep_pickup_datetime, tpep_dropoff_datetime, trip_distance, fare_amount
FROM read_parquet('data/taxi_2m.parquet')
WHERE PULocationID = 161 AND fare_amount > 30.00
"""


def main():
    os.chdir(ROOT)  # so the relative 'data/taxi_2m.parquet' path in the SQL resolves
    con = duckdb.connect()

    with open(EXPLAIN_PATH, "w") as f:
        for label, query in ("Query A (all columns)", QUERY_A), 
                            #  ("Query B (4 columns)", QUERY_B)):
            f.write(f"===== {label} =====\n")
            plan_rows = con.execute(f"EXPLAIN {query}").fetchall()
            for row in plan_rows:
                f.write(row[-1] if isinstance(row, tuple) else str(row))
                f.write("\n")
            f.write("\n")
    print(f"Wrote {EXPLAIN_PATH}")

    mb = input_mb(PARQUET_PATH)
    results = {}
    for label, condition, query in (
        ("Query A (all columns)", "query_a", QUERY_A),
        # ("Query B (4 columns)", "query_b", QUERY_B),
    ):
        print(f"\n--- {label} (DuckDB) ---")
        times, result = timed_runs(lambda q=query: con.execute(q).fetchall(), warmup=1, measured=3)
        results[condition] = result
        for i, t in enumerate(times, start=1):
            print(f"run {i}: {t:.4f}s")
        print(f"median: {median(times):.4f}s, rows: {len(result)}")

        for i, t in enumerate(times, start=1):
            append_timing_row(
                system="duckdb", task="task2", condition=condition,
                dataset_rows=2_000_000, input_format="parquet",
                input_mb_value=mb, run_number=i, time_seconds=t,
                status="OK", tool_version=duckdb.__version__ if hasattr(duckdb, "__version__") else "1.5.5",
            )

    con.close()
    print(f"\nQuery A rows: {len(results['query_a'])}")
        #   , Query B rows: {len(results['query_b'])}")


if __name__ == "__main__":
    main()
