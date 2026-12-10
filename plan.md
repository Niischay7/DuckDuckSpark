# Plan — Choosing the Right Big-Data Tool (MapReduce vs Spark vs DuckDB)

Individual graded assignment, 10% of course grade. Student ID: `2023352`.

This is a living document: the phase breakdown below was drafted upfront from the assignment brief
before any code was written, and each phase's checklist has been updated in place as it was
completed, with the `**Approach:**` line under each phase recording how it was actually carried
out and what the results turned out to be. Not part of the graded submission (see Section 16 in
the brief / README's repository structure) — this is working project tracking, not a deliverable.

## Central question

For this data, this computation, this hardware and this workload, which system is the appropriate choice?

## Learning outcomes (what this plan has to demonstrate)

- Implement a basic aggregation using the MapReduce programming model.
- Use Spark DataFrames for filtering, aggregation and joins, and inspect a Spark execution plan.
- Use DuckDB SQL to query CSV and Parquet files directly and inspect a DuckDB execution plan.
- Measure scaling behavior rather than relying on claims like "Spark is faster."
- Explain the roles of file format, data movement, startup overhead, caching, and single-machine vs distributed execution.
- Use generative AI transparently (verbatim prompts + review time in `ai/ai_usage.md`).

## Status legend

`[ ]` not started · `[~]` in progress · `[x]` done

## Phases

### Phase 0 — Environment & data (blocking everything else)

- [x] Install packages in a project-local venv (`.venv/`, Python 3.12.14 via Homebrew — system Python 3.14 has no PySpark/mrjob wheels yet): mrjob 0.7.4, pyspark 4.2.0, duckdb 1.5.5, pandas 2.3.3 (pinned `<3.0.0`), pyarrow 25.0.1, matplotlib 3.11.1
- [x] Install OpenJDK 17 via Homebrew (JDK 26 is too new — Spark 4.2.0's `Unsafe`/`Platform` init fails on it); `JAVA_HOME`/`PATH` must be exported before running Spark scripts (see README)
- [x] Record exact Python, mrjob, PySpark, DuckDB versions → in README
- [x] Raw data placed in `data/` (already had both files locally): `yellow_tripdata_2026-01.parquet` (3,724,889 rows), `taxi_zone_lookup.csv`
- [x] Run `data_prep/prepare_data.sql` (via DuckDB's Python API — no `duckdb` CLI installed) to produce the 4 fixed samples (100k/500k/1m/2m, CSV+Parquet each)
- [x] Verify row counts of every generated file — all 8 files match required counts exactly
- [x] Record machine configuration once (macOS 26.5.1, Apple M5, 10 cores, 16GB RAM, 512GB NVMe SSD, integrated GPU; CPU/GPU clock and GPU memory are `NA` — not exposed by macOS on Apple Silicon, not guessed) — in README, to be copied into every `timings.csv` row

**Approach:** DuckDB's Python API in place of the CLI (not installed) for deterministic first-N-rows sampling — `LIMIT` on `read_parquet` preserves file order without a full sort. No GPU acceleration for any timed task (GPU info recorded but unused). PySpark smoke-tested (`SparkSession` + `.count()`) and confirmed working end-to-end with JDK 17.

### Phase 1 — Part A: predictions (must precede experimentation)

- [x] Filled the 5-row prediction table (best tool + reason) for: aggregate 1M-row CSV, filter 2M-row Parquet, join 2M rows with small lookup, scale 100K→2M, repeat same query on same data → `report/observations_source.md` §1

**Approach:** Answered from first principles (fixed startup/framework overhead, columnar pushdown, broadcast-join cost, OS/Spark caching) before any code is run — DuckDB predicted ahead in every scenario due to zero JVM/process-spawn overhead in single-machine local-mode execution; wrong predictions are fine and get revisited against real numbers in Phase 8.

### Phase 2 — Task 1: one aggregation, three systems

Input `taxi_1m.csv`. Compute per `PULocationID`: `trip_count`, `avg_fare` (fare_amount non-null and >= 0).

- [x] `mapreduce/task1.py` — mrjob mapper (key=`PULocationID` int, value=`fare_amount` float) / reducer (count+sum→avg); shuffle boundary documented in the file's docstring and `report/observations_source.md` §2
- [x] `spark/task1.py` — PySpark DataFrame filter + groupBy/agg, explicit `StructType` schema (avoids an extra inference scan), self-contained warm-up+3-run timing writing to `results/timings.csv`
- [x] `duckdb/task1.sql` — equivalent SQL, executed via DuckDB's Python API (no CLI installed)
- [x] Cross-check (`scripts/run_task1.py`): **PASSED** — all 256 `PULocationID` groups agree exactly (counts) / to <1e-6 (avg_fare) across duckdb/mrjob/spark
- [x] 1 warm-up + 3 measured runs per system → `results/timings.csv` (9 rows: duckdb median 0.28s, spark median 0.70s, mrjob median 7.68s)
- [ ] Note in `observations.pdf`: which implementation needed the most conceptual plumbing vs was easiest to express (not just LOC) — deferred to Phase 8 write-up

**Approach:** Wrote the DuckDB SQL first (ground-truth aggregation semantics), mirrored it in Spark, then in mrjob where the same logic had to be split explicitly across mapper (emit `(PULocationID, fare_amount)`) and reducer (accumulate count + sum → avg). Result: mrjob is ~11x slower than Spark and ~27x slower than DuckDB at 1M rows — and verified (10-row file → ~0.3s vs 1M-row file → ~7.7s) that most of this is *not* fixed startup, it scales with row count, pointing to per-record Python-level overhead (line parsing, per-pair JSON encoding) in the local runner rather than a one-time process-boot cost. Timing/cross-check driven by `scripts/run_task1.py` (dev-only harness, not part of the graded tree — see Section 16 note in README).

### Phase 3 — Task 2: Parquet filtering and projection

Input `taxi_2m.parquet`, Spark + DuckDB only. Filter: `PULocationID = 161 AND fare_amount > 30.00` (6,735/2,000,000 rows match).

- [x] Query A (all columns) and Query B (4 columns only) in both systems — `spark/task2.py` (self-timed, writes its own explain file), `duckdb/task2.sql` + `scripts/run_task2.py` (dev harness, times + writes explain file)
- [x] 1 warm-up + 3 measured runs per query per system → 12 rows in `results/timings.csv`. Medians: Spark A 0.476s / B 0.207s (2.3x); DuckDB A 0.041s / B 0.012s (3.3x)
- [x] Saved `duckdb/task2_explain.txt` (`EXPLAIN`) and `spark/task2_explain.txt` (`df.explain(mode="formatted")`)
- [x] Row counts cross-checked: both systems return exactly 6,735 matching rows for both queries
- [ ] In `observations.pdf`: cite plan evidence for column pruning / filter pushdown; answer why fewer requested columns changes cost even though the same rows and filter are involved — findings drafted in `report/observations_source.md` §3, final write-up deferred to Phase 8

**Approach:** Ran both queries back to back in the same session so the explain output is directly comparable. Confirmed in both plans: filter pushed to the scan node (Spark's `PushedFilters` on `Scan parquet`; DuckDB's `Filters:` inside `READ_PARQUET`) in both queries, and column projection pushed to the scan too — Spark's `Scan parquet` `ReadSchema`/`Output` narrows from 20 columns (Query A) to 5 (Query B, includes `PULocationID`/`fare_amount` needed only for the filter); DuckDB's `READ_PARQUET` `Projections:` list narrows from 20 to 4. Same rows, same filter, but B reads far less off disk per row — that's why it's faster despite identical row counts.

### Phase 4 — Task 3: join with taxi-zone lookup

Inputs `taxi_2m.parquet` + `taxi_zone_lookup.csv`, Spark + DuckDB. Join `PULocationID = LocationID`, keep `fare_amount >= 0`, top 5 `Borough+Zone` by total fare (ties broken by `Zone` ascending).

- [x] `spark/task3.py` (self-timed, writes `spark/task3_explain.txt`), `duckdb/task3.sql` + `scripts/run_task3.py` (dev harness)
- [x] 1 warm-up + 3 measured runs, both systems → 6 rows in `results/timings.csv`. Medians: Spark 0.723s, DuckDB 0.018s
- [x] Result cross-checked identical in both systems (same 5 zones, same totals, same order): JFK Airport, LaGuardia Airport, Midtown Center, Upper East Side South, Upper East Side North
- [x] **Not implemented in mrjob** — 5-8 sentence design write-up in `report/observations_source.md` §4: mapper emits `(PULocationID, fare_amount)` after filtering; map-side join preferred (distribute the 265-row lookup to every mapper's memory, emit `((Borough,Zone), fare_amount)` directly) over a reduce-side join, since the lookup is tiny and a reduce-side join would force the full 2M-row side through the shuffle just to attach a label
- [x] Inspected Spark's physical plan: **`BroadcastHashJoin`/`BroadcastExchange` confirmed** (not forced) — Spark's optimizer broadcasts the 265-row lookup on its own; only one `Exchange` remains, for the post-join aggregation, not the join itself. DuckDB's plan (`HASH_JOIN`, no broadcast/exchange operators at all — single embedded process, nothing to distribute) written up as the single-machine analogue

**Approach:** Because `taxi_zone_lookup.csv` is small, the natural MapReduce answer is "distribute the lookup to every mapper" (map-side join) rather than a reduce-side join — written up rather than coded, exactly as required. Spark independently reached the equivalent conclusion (broadcast join) without being forced to.

### Phase 5 — Task 4: scaling experiment

Task 1's aggregation repeated on CSV at 100K/500K/1M/2M rows × 3 systems × 3 runs, with a warm-up per system/dataset pair.

- [x] Ran all 36 timed combinations (`scripts/run_task4.py`) → 36 rows in `results/timings.csv`, zero timeouts (all well under 900s)
- [x] Plotted rows (x) vs median seconds (y), all 3 systems on one chart → `results/scaling_plot.png` (`scripts/plot_task4.py`)
- [x] Timeout handling implemented (`scripts.bench_utils.timed_runs_with_timeout_logging`, SIGALRM-based, per-run 900s cap, stops the combo on timeout) — present in code but not exercised this run since nothing timed out
- [x] Curve-shape write-up (5 sentences) in `report/observations_source.md` §5: mrjob ~linear (0.25s fixed + ~7.5µs/row, R²≈1), DuckDB nearly flat (0.16s→0.26s), Spark grows faster in *relative* terms than DuckDB (2.5x vs 1.6x over a 20x row increase) despite reusing one warm SparkSession across all sizes
- [x] Noted explicitly: local mrjob timing is not a Hadoop-cluster proxy (widening gap reflects single-process per-row cost, not something a real cluster would show)
- [x] Flagged a partly-wrong Part A prediction for Phase 8: predicted Spark's relative disadvantage vs DuckDB would *shrink* with scale; it *grew* instead (2.1x→3.2x) — write-up + explanation in `report/observations_source.md` §5

**Approach:** Scripted the full sweep once (`scripts/run_task4.py`, loop over dataset × system) reusing `spark/task1.py`'s `aggregate()` and `mapreduce/task1.py` unchanged, plus an equivalent inline DuckDB query — Task 4 is explicitly "repeat Task 1's computation," not a new implementation. One SparkSession and one DuckDB connection started once before the whole sweep (not per dataset), per protocol.

### Phase 6 — Task 5: repeated work on the same data

Input `taxi_1m.parquet`, Spark + DuckDB. Same aggregation as Task 1.

- [x] `spark/task5.py`: uncached — load once, aggregate 5x, record all 5 times. Medians: run1 1.853s, runs 2-5 ~0.26-0.45s (median 0.277s)
- [x] `spark/task5.py`: cached — `.cache()`, materialize with `.count()` (timed separately as `task5`/`spark_cache_build`/`run_number=0`, 1.974s), then aggregate 5x — median 0.230s
- [x] `duckdb/task5.sql` driven from Python (`scripts/run_task5.py`): same connection, 5 timed executions — run1 0.0124s, runs 2-5 ~0.0022-0.0026s (median 0.0024s)
- [x] 16 rows in `results/timings.csv` (5 uncached + 1 cache-build + 5 cached + 5 duckdb)
- [x] Explained the speedup mechanism in `report/observations_source.md` §6 — sanity-checked against file size (20MB, NVMe) to rule out disk I/O as the main cause of the ~1.4s run-1 gap; attributed to Spark's one-time-per-session codegen (Janino) compilation + JVM JIT warm-up rather than OS disk caching, since a cold 20MB NVMe read should take milliseconds not seconds; DuckDB's run-1 gap (no JVM/codegen) more plausibly is caching (its own buffer manager / OS page cache)
- [x] Stated one case caching is justified (long-lived session, many repeated queries, data fits in RAM) and one where it isn't (one-shot query — cache-build cost here exceeded 8 uncached runs; working set larger than RAM)

**Approach:** Kept the Python process and SparkSession/DuckDB connection alive across all 5 runs within a condition — restarting anything would invalidate the caching comparison. Caught and corrected an initial over-claim (that OS page-cache was the dominant run-1 effect) by checking the file size against physically plausible NVMe read time before finalizing the write-up.

### Phase 7 — Task 6: choose the tool

- [x] Answered scenarios A-F in `report/observations_source.md` §7 — graded on reasoning, not on which tool is chosen. Choices: A=DuckDB, B=MapReduce, C=Spark, D=DuckDB, E=DuckDB (reject the proposed Spark cluster), F=Insufficient information

**Approach:** For each, explicitly weighed: data size vs available RAM, whether the data is already distributed, query complexity/count, and whether a cluster already exists — mirroring the assignment's own framing in Section 19. Grounded reasoning in this assignment's own measured results where relevant (Task 2's projection-pushdown speedup for A, Task 1/4's local-mode fixed-overhead findings for D/E, Task 3's broadcast-vs-shuffle logic for F) rather than restating generic tool descriptions.

### Phase 8 — Report: `report/observations.pdf`

Max 2 pages. Must contain, in order: prediction table, Task 4 scaling plot, one summary timing table, 3 surprising observations, 1 wrong/partly-wrong prediction + what was learned, Task 2/3 plan notes, Task 6 answers, ≤150-word conclusion on "what factor other than dataset size most influenced tool choice."

- [x] Built `report/observations.pdf` (exactly 2 pages) via `scripts/build_report.py` (matplotlib `PdfPages` — no pandoc/wkhtmltopdf/weasyprint available locally, and matplotlib was already a required dependency, so no new one was added). Content distilled from the fuller working notes in `report/observations_source.md` §1-§7
- [x] All required sections present in order: prediction table, scaling plot, summary timing table (Tasks 1/2/3/5), 3 surprising observations, the Task 4 wrong-prediction reflection, Task 2/3 plan notes, Task 6 table, conclusion (124/150 words)
- [x] Kept to 2 pages — compact tables (2-line wrapped cells for Task 6), one plot, condensed prose; iterated twice on layout after the first render clipped several table cells at the page margin (fixed via `GridSpec` left/right margins + shortened cell text)

**Approach:** Installed `pdftoppm` (poppler) to visually verify the rendered PDF pages before finalizing — caught real margin/clipping bugs in the first two render attempts this way rather than shipping a report with cut-off text.

### Phase 9 — AI usage log

- [x] `ai/ai_usage.md` written as a single entry (`A1`) covering the implementation work across all tasks in this interactive session, with total review time (120 minutes) as self-reported by the student
- [x] Every graded deliverable file that contains AI-drafted code is marked with `# AI-ASSISTED: A1` (or `-- AI-ASSISTED: A1` in `.sql` files): `mapreduce/task1.py`, `spark/task1.py`, `spark/task2.py`, `spark/task3.py`, `spark/task5.py`, `duckdb/task1.sql`, `duckdb/task2.sql`, `duckdb/task3.sql`, `duckdb/task5.sql`

**Approach:** On-demand, user-initiated — Claude did not propose entries after each phase; when the user brought it up, a 4-entry breakdown (one per major design area, with individual review-time estimates) was drafted and offered first, then the user opted for one consolidated entry instead, which is what's in `ai/ai_usage.md` now.

### Phase 10 — Packaging & viva prep

- [ ] Confirm `results/timings.csv` has one row per measured run, every column populated, machine config repeated in every row
- [ ] Confirm no raw taxi datasets are included in the submission ZIP
- [ ] Zip as `A1_<student_id>.zip` containing one top-level folder `A1_<student_id>/` matching the Section 16 tree
- [ ] Re-read README for accuracy (commands actually work as written)
- [ ] Rehearse viva prompts: change `PULocationID` 161→other and predict effect; change fare threshold 30→50; add `Borough` to an aggregation after the join; state mapper key/value and what reaches the reducer; identify a Spark stage causing data movement; explain a plan line; explain one AI-assisted block; predict runtime effect of a much larger input

## Topics / technologies in play

- **MapReduce programming model** — map/shuffle/reduce, explicit key/value emission, `mrjob` local runner (explicitly *not* a Hadoop-cluster performance proxy)
- **Apache Spark** — DataFrame API, local mode (`local[*]`), lazy evaluation vs materialization, logical/physical plans (`.explain(mode="formatted")`), broadcast vs shuffle joins, `.cache()`/`.persist()` semantics
- **DuckDB** — SQL directly over CSV and Parquet files, `EXPLAIN` plans, embedded single-process execution
- **File formats** — CSV (row-oriented, no pushdown) vs Parquet (columnar, supports projection/predicate pushdown)
- **Query optimization concepts** — column pruning, filter pushdown, join strategy selection (broadcast vs shuffle/reduce-side)
- **Benchmarking methodology** — warm-up + median-of-3 (or 5) protocol, wall-clock measurement boundaries, timeout handling
- **Systems reasoning** — fixed startup overhead vs input-size scaling, OS-level page caching, single-machine vs distributed execution tradeoffs, when a cluster is/isn't justified
- **Tooling** — Python, pandas, pyarrow, matplotlib for the scaling plot

## Open items / blockers

None currently.
