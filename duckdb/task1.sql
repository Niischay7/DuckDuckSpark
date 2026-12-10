-- Task 1 - DuckDB SQL implementation.
-- Input: taxi_1m.csv (also reused for Task 4 at 100k/500k/1m/2m row sizes).
--
-- Required computation: for every non-null PULocationID, compute
--   (i) trip_count = number of trips
--   (ii) avg_fare   = average fare_amount
-- considering only rows where fare_amount is non-null and fare_amount >= 0.
--
-- Output columns: PULocationID, trip_count, avg_fare

-- Path is relative to the project root (where scripts/run_task1.py and
-- scripts/run_task4.py execute from).

-- AI-ASSISTED: A2 (see ai/ai_usage.md)

SELECT
    PULocationID,
    COUNT(*) AS trip_count,
    AVG(fare_amount) AS avg_fare
FROM read_csv('data/taxi_1m.csv', HEADER = TRUE)
WHERE PULocationID IS NOT NULL
  AND fare_amount IS NOT NULL
  AND fare_amount >= 0
GROUP BY PULocationID;
