-- Task 3 - Join with the taxi-zone lookup (DuckDB).
-- Inputs: data/taxi_2m.parquet, data/taxi_zone_lookup.csv (paths relative to project root)
--
-- Required computation: join PULocationID with LocationID, keep rows with
-- fare_amount >= 0, compute total fare_amount per Borough + Zone, return
-- the top 5 pickup zones by total fare revenue (ties broken by Zone name
-- ascending).
--
-- Output columns: Borough, Zone, total_fare

-- AI-ASSISTED: A4 (see ai/ai_usage.md)

SELECT
    z.Borough,
    z.Zone,
    SUM(t.fare_amount) AS total_fare
FROM read_parquet('data/taxi_2m.parquet') t
JOIN read_csv('data/taxi_zone_lookup.csv', HEADER = TRUE) z
  ON t.PULocationID = z.LocationID
WHERE t.fare_amount >= 0
GROUP BY z.Borough, z.Zone
ORDER BY total_fare DESC, z.Zone ASC
LIMIT 5;
