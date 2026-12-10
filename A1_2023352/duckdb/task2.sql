-- Task 2 - Parquet filtering and projection (DuckDB).
-- Input: data/taxi_2m.parquet (path relative to project root)
-- Fixed filter: PULocationID = 161 AND fare_amount > 30.00
-- 6,735 rows match this filter out of 2,000,000.
--
-- Query A: all columns for matching rows.
-- Query B: only tpep_pickup_datetime, tpep_dropoff_datetime, trip_distance,
--          fare_amount for matching rows.

-- AI-ASSISTED: A3 (see ai/ai_usage.md)

-- Query A
SELECT *
FROM read_parquet('data/taxi_2m.parquet')
WHERE PULocationID = 161 AND fare_amount > 30.00;

-- Query B
SELECT tpep_pickup_datetime, tpep_dropoff_datetime, trip_distance, fare_amount
FROM read_parquet('data/taxi_2m.parquet')
WHERE PULocationID = 161 AND fare_amount > 30.00;
