-- Run from a folder that contains yellow_tripdata_2026-01.parquet
-- Usage: duckdb < data_prep/prepare_data.sql   (or paste into the DuckDB CLI)
-- Produces the four fixed deterministic samples (first N rows, file order, no reordering).

COPY (SELECT * FROM read_parquet('yellow_tripdata_2026-01.parquet') LIMIT 100000)
TO 'taxi_100k.parquet' (FORMAT PARQUET);
COPY (SELECT * FROM read_parquet('yellow_tripdata_2026-01.parquet') LIMIT 100000)
TO 'taxi_100k.csv' (FORMAT CSV, HEADER TRUE);

COPY (SELECT * FROM read_parquet('yellow_tripdata_2026-01.parquet') LIMIT 500000)
TO 'taxi_500k.parquet' (FORMAT PARQUET);
COPY (SELECT * FROM read_parquet('yellow_tripdata_2026-01.parquet') LIMIT 500000)
TO 'taxi_500k.csv' (FORMAT CSV, HEADER TRUE);

COPY (SELECT * FROM read_parquet('yellow_tripdata_2026-01.parquet') LIMIT 1000000)
TO 'taxi_1m.parquet' (FORMAT PARQUET);
COPY (SELECT * FROM read_parquet('yellow_tripdata_2026-01.parquet') LIMIT 1000000)
TO 'taxi_1m.csv' (FORMAT CSV, HEADER TRUE);

COPY (SELECT * FROM read_parquet('yellow_tripdata_2026-01.parquet') LIMIT 2000000)
TO 'taxi_2m.parquet' (FORMAT PARQUET);
COPY (SELECT * FROM read_parquet('yellow_tripdata_2026-01.parquet') LIMIT 2000000)
TO 'taxi_2m.csv' (FORMAT CSV, HEADER TRUE);

-- After running, verify row counts before starting timed experiments, e.g.:
-- SELECT COUNT(*) FROM read_parquet('taxi_100k.parquet');  -- expect 100000
-- SELECT COUNT(*) FROM read_parquet('taxi_500k.parquet');  -- expect 500000
-- SELECT COUNT(*) FROM read_parquet('taxi_1m.parquet');    -- expect 1000000
-- SELECT COUNT(*) FROM read_parquet('taxi_2m.parquet');    -- expect 2000000
