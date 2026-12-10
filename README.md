# Duck, Duck, Spark

### MapReduce vs Apache Spark vs DuckDB: Choosing the Right Big-Data Tool

A controlled experiment that solves the same analytical tasks on **NYC Yellow Taxi data (Jan 2026)** with three systems:
**MapReduce** (`mrjob`), **Apache Spark** (PySpark, local mode) and **DuckDB** (embedded SQL). It measures wall-clock time, inspects execution plans (map/shuffle boundaries, Spark physical plans, DuckDB `EXPLAIN`) and reasons about *which tool fits which workload*, without relying on claims like "Spark is faster".

> Course project: Big Data Analytics (BDA), Assignment 1.

## Experiments

| Task | Workload | Data |
|---|---|---|
| 1 | Group-by aggregation (trip count and average fare per pickup zone) on all three systems, results cross-checked | 1M-row CSV |
| 2 | Parquet filter: all 20 columns vs 4 columns (projection pushdown) | 2M-row Parquet |
| 3 | Join with the taxi-zone lookup table (broadcast join check) | 2M rows + lookup |
| 4 | Scaling: the same aggregation at 100K / 500K / 1M / 2M rows | CSV |
| 5 | Repeated query: Spark uncached, Spark `.cache()`, DuckDB | 1M-row Parquet |
| 6 | Tool choice for six real-world scenarios | — |

Each measurement is the median of 3 timed runs after an unrecorded warm-up. All three systems' results were cross-checked and match exactly.

## Results

### Task 4: Scaling (median seconds)
![Scaling plot](results/scaling_plot.png)

| Rows | DuckDB | Spark | MapReduce (mrjob) |
|---|---|---|---|
| 100K | 0.162 | 0.339 | 0.997 |
| 500K | 0.165 | 0.490 | 3.914 |
| 1M | 0.229 | 0.563 | 7.618 |
| 2M | 0.264 | 0.857 | 15.258 |

### Other findings
| Task | DuckDB | Spark | Notes |
|---|---|---|---|
| 1: Aggregation (1M CSV) | **0.28 s** | 0.70 s | mrjob: 7.68 s |
| 2: 4-column vs 20-column Parquet read | 0.041 → **0.012 s** (3.3×) | 0.476 → 0.207 s (2.3×) | column pruning pays off on both |
| 3: Join with zone lookup | **0.018 s** | 0.723 s | Spark picks a broadcast hash join |
| 5: Repeated query (runs 2–5) | **~2.4 ms** | 0.19–0.23 s cached | uncached Spark's first run: 1.85 s |

### Which tool when?
- **DuckDB:** single-machine analytics on data up to tens of GB (Parquet or CSV), especially repeated SQL. It has no JVM or cluster startup cost.
- **Spark:** multi-stage, iterative pipelines (joins, feature engineering, ML) on data **already distributed** across a cluster.
- **MapReduce:** one fault-tolerant batch job over huge data that already sits on many machines (data locality).
- **Don't** set up a cluster for a 2 GB dataset just "because it's Big Data".

The full reasoning, execution-plan analysis and predictions vs outcomes are in [`report/observations.pdf`](report/observations.pdf).

## Repository layout

```
data_prep/prepare_data.sql   builds the 100K/500K/1M/2M CSV + Parquet samples
mapreduce/task1.py           mrjob aggregation
spark/task{1,2,3,5}.py       PySpark jobs (+ *_explain.txt physical plans)
duckdb/task{1,2,3,5}.sql     DuckDB queries (+ EXPLAIN output)
scripts/run_task*.py         timing harnesses, cross-checks, scaling plot
results/                     timings.csv, scaling_plot.png
report/observations.pdf      2-page write-up
DETAILS.md                   full setup, versions, machine config, reproduction steps
```

Large data files are not in the repo. Download `yellow_tripdata_2026-01.parquet` and `taxi_zone_lookup.csv` from the [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) website into `data/`, then run `data_prep/prepare_data.sql`. `taxi_100k.csv` is included.

## Quick start

```bash
pip install mrjob pyspark duckdb pandas pyarrow matplotlib setuptools   # Java 17 is needed for Spark
python scripts/run_task1.py
python scripts/run_task4.py && python scripts/plot_task4.py
```

**Tech:** Python · mrjob · PySpark · DuckDB · Parquet · matplotlib
