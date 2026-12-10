# Commands walkthrough — run everything yourself

Purpose: a task-by-task guide so you can run each piece yourself, see the output, and understand
*why* it's built the way it is before we package the final submission (Phase 10). Not part of the
graded submission — this is a learning/viva-prep aid, same status as `plan.md`.

For each task: what it computes and why, the exact command(s), and the output we actually got when
we ran it (so you can compare your own run against it).

---

## 0. Setup (run once per terminal session)

```bash
cd "/Users/niischay/Desktop/BDA Assignment-1"
source .venv/bin/activate
export JAVA_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
```

Why: `.venv` is a project-local virtualenv on Python 3.12 (your system Python 3.14 has no
PySpark/mrjob wheels yet). `JAVA_HOME` must point at OpenJDK 17 specifically — we tried the newest
available JDK (26) first and Spark's internal `Unsafe`/`Platform` init crashed on it; 17 (an LTS
release) is what Spark 4.x actually supports. Every command below assumes this block has been run
first in that shell.

Quick sanity check this all worked:

```bash
python -c "import duckdb, pyspark, mrjob; print('duckdb', duckdb.__version__ if hasattr(duckdb,'__version__') else 'ok', 'pyspark', pyspark.__version__, 'mrjob', mrjob.__version__)"
```

---

## Task 1 — one aggregation, three systems

**What it computes:** for every non-null `PULocationID` in `data/taxi_1m.csv`, the trip count and
average `fare_amount` (only rows where `fare_amount` is non-null and `>= 0`). The same computation,
expressed three different ways, is the whole point — it's how the assignment makes you feel the
difference in *how much you have to state explicitly* between a SQL engine, a DataFrame API, and
raw MapReduce.

**Files:** `duckdb/task1.sql`, `spark/task1.py`, `mapreduce/task1.py`

Run each system individually:

```bash
python mapreduce/task1.py data/taxi_1m.csv 2>/dev/null | head -5
```
Output (key = PULocationID, value = `[trip_count, avg_fare]`):
```
238	[28, 12.8]
239	[50, 13.57]
24	[5, 25.68]
```

```bash
python spark/task1.py
```
Output (tail):
```
run 1: 0.9536s
run 2: 0.7014s
run 3: 0.6154s
median: 0.7014s
Row(PULocationID=148, trip_count=9060, avg_fare=16.828459161147904)
...
```

Or run all three at once, timed properly (1 warm-up + 3 measured runs each) plus a cross-check that
all three agree with each other:

```bash
python scripts/run_task1.py
```
Output (tail):
```
Running DuckDB...    median: 0.2809s
Running mrjob...     median: 7.6775s
Running Spark...     median: 0.7001s
CROSS-CHECK PASSED: all 256 PULocationID groups agree across duckdb/mrjob/spark
```

**Why the huge gap?** mrjob isn't slow because of one-time startup — a 10-row file finishes in
~0.3s, but the 1M-row file takes ~7.7s. That's per-record cost inside the local runner (pure-Python
line parsing, JSON-encoding every intermediate key/value pair), not a fixed cost. See
`mapreduce/task1.py`'s docstring for the exact mapper key/value/shuffle description you'll need to
be able to state in the viva.

**Where results land:** `results/timings.csv` (9 rows: `system=duckdb/mapreduce/spark`,
`task=task1`).

---

## Task 2 — Parquet filtering and projection

**What it computes:** two queries against `data/taxi_2m.parquet`, same filter
(`PULocationID = 161 AND fare_amount > 30.00`, 6,735 of 2,000,000 rows match) — Query A returns all
20 columns, Query B returns only 4. The point is to see that identical rows + identical filter can
still cost differently depending on how many *columns* you ask for.

**Files:** `spark/task2.py`, `duckdb/task2.sql`

```bash
python spark/task2.py
```
Output (tail):
```
--- Query A (all columns) ---
median: 0.4757s, rows: 6735
--- Query B (4 columns) ---
median: 0.2074s, rows: 6735
```
This also writes `spark/task2_explain.txt` (required deliverable).

```bash
python scripts/run_task2.py
```
Output:
```
Query A (all columns) (DuckDB) -- median: 0.0406s, rows: 6735
Query B (4 columns) (DuckDB) -- median: 0.0123s, rows: 6735
```
This writes `duckdb/task2_explain.txt` (required deliverable).

**Look at the explain files** — this is the actual evidence for the report:

```bash
open spark/task2_explain.txt duckdb/task2_explain.txt   # or: cat them
```
Look for: Spark's `Scan parquet` node has `ReadSchema` listing 20 columns for Query A vs 5 for
Query B, and `PushedFilters` on both. DuckDB's `READ_PARQUET` node has a `Projections:` block that
narrows the same way, and a `Filters:` block. Same filter pushed to the scan either way — the cost
difference is purely I/O volume from reading fewer columns.

**Where results land:** `results/timings.csv` (12 rows: 2 systems × 2 queries × 3 runs).

---

## Task 3 — join with the taxi-zone lookup

**What it computes:** join `data/taxi_2m.parquet` (`PULocationID`) with
`data/taxi_zone_lookup.csv` (`LocationID`), keep `fare_amount >= 0`, sum fare per `Borough+Zone`,
return the top 5 by total fare (ties broken by `Zone` ascending).

**Files:** `spark/task3.py`, `duckdb/task3.sql`

```bash
python spark/task3.py
```
Output (tail):
```
Broadcast join present in plan: True
median: 0.7226s
Row(Borough='Queens', Zone='JFK Airport', total_fare=6849853.78...)
Row(Borough='Queens', Zone='LaGuardia Airport', total_fare=2825841.42...)
Row(Borough='Manhattan', Zone='Midtown Center', total_fare=1475111.82...)
...
```
Also writes `spark/task3_explain.txt` (kept for reference; not a required deliverable per the
brief, only Task 2's explain files are).

```bash
python scripts/run_task3.py
```
Output:
```
median: 0.0181s
('Queens', 'JFK Airport', 6849853.78)
...
CROSS-CHECK vs Spark: PASSED
```

**What to look for in `spark/task3_explain.txt`:** `BroadcastHashJoin` / `BroadcastExchange` on the
CSV (lookup) side — Spark chose to broadcast the tiny 265-row table on its own, we never forced it.
DuckDB has no such operator at all in its plan (just `HASH_JOIN`) since a single embedded process
has nothing to distribute to. **mrjob is deliberately not implemented for this task** — the brief
asks for a written design instead (see `report/observations_source.md` §4): map-side join,
distribute the lookup to every mapper, same reasoning Spark's optimizer reached on its own.

**Where results land:** `results/timings.csv` (6 rows).

---

## Task 4 — scaling experiment

**What it computes:** the exact Task 1 aggregation, repeated on CSV at 100K/500K/1M/2M rows, all 3
systems, 3 runs each (36 combinations total). This is the big one — it's what actually lets you see
*shape*, not just a single number.

**Files:** `scripts/run_task4.py` (the sweep), `scripts/plot_task4.py` (the chart)

```bash
python scripts/run_task4.py
```
This takes a couple of minutes (mrjob alone is ~110s total across all its runs). Output (tail):
```
=== Summary (median seconds) ===
    ['duckdb', '0.1624', '0.1654', '0.2289', '0.2640']
    ['spark', '0.3389', '0.4901', '0.5634', '0.8573']
    ['mapreduce', '0.9973', '3.9142', '7.6184', '15.2584']
```

```bash
python scripts/plot_task4.py
open results/scaling_plot.png
```

**What to look at in the plot:** mrjob's line is almost straight (linear growth — no meaningful
fixed cost to amortize), DuckDB's is nearly flat, Spark sits in between but its own *relative*
growth (2.5x from 100K→2M) is actually bigger than DuckDB's (1.6x) even though Spark's absolute
numbers are much smaller than mrjob's. This is the fact that contradicted our own Part A
prediction — worth being able to explain in the viva why we were wrong (see
`report/observations_source.md` §5).

**Where results land:** `results/timings.csv` (36 rows), `results/scaling_plot.png`.

---

## Task 5 — repeated work on the same data

**What it computes:** the Task 1 aggregation, run 5 times in a row on `data/taxi_1m.parquet`,
without restarting anything — once with Spark caching disabled, once with it enabled
(`.cache()` + a separate timed `.count()` to force materialization), and once in DuckDB.

**Files:** `spark/task5.py`, `duckdb/task5.sql`

```bash
python spark/task5.py
```
Output (tail):
```
=== Uncached ===
run 1: 1.8525s
run 2: 0.4496s
...
median: 0.2770s
=== Cached ===
cache build (.count()): 1.9740s
run 1: 0.4894s
...
median: 0.2298s
```

```bash
python scripts/run_task5.py
```
Output:
```
run 1: 0.0124s (rows: 256)
run 2: 0.0026s (rows: 256)
...
median: 0.0024s
```

**The interesting bit:** run 1 is dramatically slower than runs 2-5 *even in the uncached Spark
condition*, where nothing is explicitly cached. We initially assumed that was OS disk-page
caching — but the file is only ~20MB, and a cold NVMe read of 20MB should take milliseconds, not
the ~1.4s gap we saw. We corrected the write-up: it's Spark's own one-time-per-session cost
(compiling generated code via Janino, then JVM JIT warm-up), not disk I/O. Worth being able to
explain that correction if asked in the viva — see `report/observations_source.md` §6.

**Where results land:** `results/timings.csv` (16 rows: 5 uncached + 1 `spark_cache_build` at
`run_number=0` + 5 cached + 5 duckdb).

---

## Task 6 — choose the tool (no commands, pure reasoning)

No code — six scenarios, each answered with a tool choice + 2-3 sentence justification, in
`report/observations_source.md` §7 (compressed further into the PDF). Nothing to run; worth
re-reading that section so you can defend each choice in the viva without notes.

---

## Building the final report

```bash
python scripts/build_report.py
open report/observations.pdf
```

Regenerates `report/observations.pdf` (2 pages) from the numbers baked into
`scripts/build_report.py` — if you change any underlying result, that script's hardcoded tables
need to be updated to match (it does not re-read `timings.csv` automatically).

---

## Everything at once (clean run from scratch)

If you want to reproduce every number from a clean `results/timings.csv`:

```bash
head -1 results/timings.csv > /tmp/h.csv && mv /tmp/h.csv results/timings.csv   # reset to header only
python scripts/run_task1.py
python spark/task2.py && python scripts/run_task2.py
python spark/task3.py && python scripts/run_task3.py
python scripts/run_task4.py && python scripts/plot_task4.py
python spark/task5.py && python scripts/run_task5.py
python scripts/build_report.py
```

Expect small timing differences run-to-run (normal — that's why we take medians of 3), but the
*shape* of every result (which system wins, by roughly how much, cross-check pass/fail) should
match what's documented above.
