-- Task 5 - Repeated work on the same data (DuckDB side).
-- Input: data/taxi_1m.parquet (path relative to project root)
-- Query: same aggregation as Task 1.
--
-- Run this query 5 times in the SAME DuckDB connection (do not restart
-- DuckDB between runs) and record all 5 runtimes. Driven from Python via
-- scripts/run_task5.py (one duckdb.connect(), 5 timed executions), since no
-- duckdb CLI is installed locally - see README.

-- AI-ASSISTED: A6 (see ai/ai_usage.md)

SELECT
    PULocationID,
    COUNT(*) AS trip_count,
    AVG(fare_amount) AS avg_fare
FROM read_parquet('data/taxi_1m.parquet')
WHERE PULocationID IS NOT NULL
  AND fare_amount IS NOT NULL
  AND fare_amount >= 0
GROUP BY PULocationID;
