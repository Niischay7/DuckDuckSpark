# observations.pdf — working source

Student ID: 2023352. This file accumulates report content phase by phase; it gets laid out into
the final 2-page `report/observations.pdf` in Phase 8, once Tasks 1-6 have produced real numbers.

## 1. Part A — predictions (made before any timed run)

| Scenario | Predicted best tool | Reason |
|---|---|---|
| Aggregate a 1M-row CSV by pickup location | DuckDB | Single-machine aggregation at this size is dominated by fixed startup cost, not raw throughput. DuckDB has no JVM/framework to boot and no per-record Python overhead, so its vectorized scan+group-by should beat both Spark (JVM/SparkSession startup) and mrjob (process-per-task, JSON-serialized records) at 1M rows. |
| Filter a 2M-row Parquet file and return four columns | DuckDB | Parquet lets both Spark and DuckDB push the filter and column projection to the scan, so the row-group pruning benefit should be similar. DuckDB's embedded single-process model avoids JVM startup and inter-process serialization, so it should still come out ahead at this data size on one laptop. |
| Join 2M taxi rows with the small zone lookup | DuckDB, Spark close behind | The lookup table is tiny, so a broadcast/map-side join is the right strategy for both engines and neither should shuffle the large side. DuckDB should win on constant-factor overhead alone; Spark should be competitive once its broadcast plan kicks in, since a broadcast join avoids Spark's costliest operation (shuffling the large table). |
| Scale the same aggregation from 100K to 2M rows | DuckDB across the whole range; Spark narrows the gap at 2M | mrjob's fixed per-run overhead (process spawn, per-record (de)serialization) should dominate at every size tested here, keeping it slowest throughout. Spark's large, mostly-fixed startup cost should amortize better as rows grow, so its *relative* disadvantage should shrink from 100K to 2M, but DuckDB's low fixed cost and vectorized engine should keep it ahead at all four sizes on this laptop. |
| Repeat the same analytical query several times on the same data | DuckDB fastest; cached Spark closes in; both beat uncached Spark | After the first run, OS page cache should make the Parquet file "hot" for everyone. DuckDB has no per-run framework state to rebuild, so it should stay fast and flat. Spark without `.cache()` re-reads and re-plans every run; with `.cache()` (and the cache forced via `count()`), Spark should approach DuckDB's repeated-run time because the DataFrame is already materialized in memory. |

**Note:** predictions are not graded on correctness — they get revisited against the actual Task
1/2/3/4/5 numbers in Section 5 of this report ("prediction that was wrong or only partly correct").

## 2. Task 1 — one aggregation, three systems

Input: `taxi_1m.csv`. Median of 3 measured runs (1 unrecorded warm-up each):

| System | Median time (s) | Run 1 | Run 2 | Run 3 |
|---|---|---|---|---|
| DuckDB | 0.281 | 0.281 | 0.303 | 0.213 |
| Spark | 0.700 | 0.905 | 0.670 | 0.700 |
| MapReduce (mrjob, local) | 7.678 | 7.668 | 7.678 | 7.749 |

Cross-check: all 256 `PULocationID` groups agree exactly on `trip_count` and to within 1e-6 on
`avg_fare` across all three implementations — **PASSED**.

**Mapper key/value and shuffle boundary (mrjob):**
- Mapper key = `PULocationID` (int)
- Mapper value = `fare_amount` (float) for that one trip
- What crosses the shuffle: every `(PULocationID, fare_amount)` pair from every mapper is grouped
  by key, so each reducer call receives one `PULocationID` plus an iterator over every fare value
  routed to it from the whole mapper output.

**Conceptual plumbing:** mrjob required the most — the aggregation logic (which SQL/DataFrame
express as one `GROUP BY`/`groupBy().agg()` call) had to be manually split into an explicit
mapper (parse a raw CSV line by column index, filter, emit key/value) and a reducer (manually
accumulate count and running sum to compute the average, since there's no built-in `AVG`). DuckDB
was the easiest to express — the required computation is a single `SELECT ... GROUP BY` with no
setup beyond pointing `read_csv` at the file. This is a difference in *what has to be stated
explicitly* (grouping and shuffle mechanics vs. a declarative aggregate), not primarily a
lines-of-code difference — mrjob's mapper/reducer are only ~30 lines total.

**Runtime:** mrjob on a near-empty 10-row file completes in ~0.3s (mostly Python interpreter +
runner startup), vs. ~7.7s at 1M rows — so most of that ~7.4s difference is *not* fixed startup
cost, it scales with row count. This points to per-record overhead in the local runner itself
(each line is parsed in pure Python, and each intermediate mapper→reducer key/value pair is
JSON-encoded/decoded individually) rather than a one-time JVM/process boot cost the way Spark's
overhead behaves. This is exactly why the assignment warns that local mrjob timing must not be
read as Hadoop-cluster performance: a real cluster amortizes this differently (parallel JVM/
container tasks, not a single-process Python line-by-line loop).

## 3. Task 2 — Parquet filtering and projection

Input: `taxi_2m.parquet`. Filter: `PULocationID = 161 AND fare_amount > 30.00` — 6,735 of
2,000,000 rows match (same result set size for both queries in both systems, confirmed by row
count). Median of 3 measured runs (1 unrecorded warm-up each):

| System | Query A (all 20 cols) | Query B (4 cols) | Speedup B vs A |
|---|---|---|---|
| Spark | 0.476s | 0.207s | 2.3x |
| DuckDB | 0.041s | 0.012s | 3.3x |

**Why B is cheaper than A despite identical rows and identical filter:** both engines push the
filter down to the Parquet scan (Spark: `PushedFilters` listed directly on the `Scan parquet`
node; DuckDB: a `Filters:` block inside `READ_PARQUET`), so neither system pays to filter after
reading everything — the row selection itself costs the same in A and B. What differs is how much
*column* data gets read off disk per matching row. Parquet is columnar and stores each column in
its own set of pages, so a scan that only needs 4 columns can skip reading the on-disk bytes for
the other 16 entirely. The plans show this directly:

- Spark's `Scan parquet` `Output`/`ReadSchema` lists all 20 columns for Query A, but only 5 for
  Query B (`tpep_pickup_datetime`, `tpep_dropoff_datetime`, `trip_distance`, `PULocationID`,
  `fare_amount` — the last two needed only to evaluate the filter, then dropped by a `Project`
  node above the `Filter`).
- DuckDB's `READ_PARQUET` node lists a `Projections:` block that narrows the same way — 20 columns
  for A, 4 for B (`fare_amount`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`,
  `trip_distance`).

So "same rows, same filter, different cost" comes down to I/O volume, not row-selection work:
requesting fewer columns means fewer bytes physically read from the Parquet file, which is exactly
what column pruning is for. This wouldn't happen on row-oriented CSV, where every column for a row
lives together on disk and has to be read regardless of what's selected.

## 4. Task 3 — join with the taxi-zone lookup

Inputs: `taxi_2m.parquet` (2M rows) + `taxi_zone_lookup.csv` (265 rows). Top 5 pickup zones by
total fare revenue, ties broken by Zone ascending. Median of 3 measured runs:

| System | Median time (s) |
|---|---|
| Spark | 0.723 |
| DuckDB | 0.018 |

Result (identical in both systems, cross-checked exactly):

| Borough | Zone | total_fare |
|---|---|---|
| Queens | JFK Airport | 6,849,853.78 |
| Queens | LaGuardia Airport | 2,825,841.42 |
| Manhattan | Midtown Center | 1,475,111.82 |
| Manhattan | Upper East Side South | 1,281,774.03 |
| Manhattan | Upper East Side North | 1,223,447.97 |

**Spark join strategy (observed, not forced):** the physical plan (`spark/task3_explain.txt`)
shows `BroadcastHashJoin Inner BuildRight` with a `BroadcastExchange` on the CSV (lookup) side —
Spark's cost-based optimizer chose to broadcast the 265-row lookup table to every partition of the
2M-row Parquet side rather than shuffling both sides, since the lookup is tiny relative to Spark's
`spark.sql.autoBroadcastJoinThreshold`. The plan also confirms projection pushdown on the Parquet
scan: only `PULocationID` and `fare_amount` are read (2 of 20 columns) since that's all the join
and filter need. One `Exchange` (hash-repartition by `Borough, Zone`) still appears, but it's for
the post-join aggregation, not the join itself — the join step needed no shuffle at all because
one side was broadcast.

**DuckDB join strategy:** DuckDB's plan shows a plain `HASH_JOIN` with `READ_PARQUET` (2 of 20
columns, filter pushed to the scan) on one side and `READ_CSV` (~616 rows scanned) on the other —
no separate "broadcast" step exists or is needed, because DuckDB is a single embedded process on
one machine: there are no other workers to distribute the small table to. It simply builds an
in-memory hash table from the smaller input and probes it with the larger one, which is the
single-machine analogue of what Spark's broadcast join achieves on a cluster. This is the clearest
data-movement contrast between the two systems in this assignment: Spark's plan has explicit
`Exchange`/`BroadcastExchange` operators because data movement between processes/executors is a
real, name-able cost even in local mode; DuckDB's plan has none, because there is nothing to move
between processes in the first place.

**MapReduce design (not implemented in code, per the assignment's instruction):** The mapper would
read each `taxi_2m.parquet`/CSV trip row, filter `fare_amount >= 0`, and emit
`(PULocationID, fare_amount)`. Since the lookup table is tiny (265 rows, ~12KB), the natural
MapReduce answer is **not** a reduce-side join — it's a map-side join: distribute
`taxi_zone_lookup.csv` to every mapper's local memory (e.g. via Hadoop's distributed cache), so
each mapper looks up `Borough`/`Zone` for its `PULocationID` immediately and emits
`((Borough, Zone), fare_amount)` directly, skipping a join-specific shuffle entirely. The reducer
then only needs to sum `fare_amount` per `(Borough, Zone)` key and the final top-5 selection can
happen in a single reducer or as a tiny second pass. A reduce-side join (emitting tagged records
from both datasets keyed by `PULocationID`/`LocationID` and joining them inside the reducer) would
work too, but it forces the entire 2M-row trip dataset through the shuffle a second time just to
attach a Borough/Zone label — unnecessary work when the lookup already fits comfortably in every
mapper's memory. This mirrors exactly what Spark chose on its own: broadcast the small side,
avoid shuffling the large one.

## 5. Task 4 — scaling experiment

Same Task 1 aggregation, CSV input, 100K/500K/1M/2M rows, all 3 systems, median of 3 runs (no
timeouts at any size — see `results/scaling_plot.png`):

| Rows | DuckDB | Spark | MapReduce (mrjob) |
|---|---|---|---|
| 100K | 0.162s | 0.339s | 0.997s |
| 500K | 0.165s | 0.490s | 3.914s |
| 1M | 0.229s | 0.563s | 7.618s |
| 2M | 0.264s | 0.857s | 15.258s |

**Curve shape:** MapReduce grows almost perfectly linearly with row count (a linear fit through
the four points gives roughly 0.25s fixed + ~7.5µs/row, R² near 1) — local mrjob has very little
amortizable fixed cost relative to its steep per-row cost, so its line goes essentially straight
up. DuckDB is nearly flat (0.16s → 0.26s across a 20x increase in rows) because its vectorized,
columnar execution engine processes rows so cheaply that the whole curve sits close to its fixed
per-query overhead (parsing the CSV header, planning, connection setup) rather than growth in
per-row work. Spark sits between the two in absolute terms but its own growth is *not* small in
relative terms: 0.339s → 0.857s is a 2.5x increase for a 20x increase in rows, versus DuckDB's
1.6x increase over the same range — Spark's per-task scheduling/serialization overhead is real
even with the JVM/SparkSession already warm, so it scales better than mrjob but worse than DuckDB.
At 2M rows, mrjob is ~58x slower than DuckDB and ~18x slower than Spark; at 100K rows those ratios
are only ~6x and ~3x — the gap widens sharply with size, which is exactly why local mrjob timing
cannot be read as a proxy for a real Hadoop cluster's behavior (Section 19): a cluster parallelizes
the per-row cost that dominates here across many machines, whereas this single-process local
runner cannot.

**Revisiting the Part A prediction (candidate for the "wrong/partly correct" report section):** §1
predicted "Spark's *relative* disadvantage [vs DuckDB] should shrink from 100K to 2M" because its
large fixed startup cost would amortize better at scale. The opposite happened: Spark/DuckDB's
ratio *grew* from ~2.1x at 100K to ~3.2x at 2M. The reused SparkSession across all four sizes
already removes JVM/session startup as a per-size variable (it's a one-time cost, incurred before
the sweep, and same protocol used for Spark in every other task too) — so what's left scaling
with rows is Spark's per-task/per-partition scheduling and serialization overhead, which DuckDB's
single-process vectorized engine simply doesn't have. The lesson: "fixed overhead amortizes with
scale" is only true for the *startup* component; Spark also carries a smaller but real per-row
distributed-execution tax that a much cheaper single-process engine avoids entirely, and that tax
is what shows up once startup is no longer the variable.

## 6. Task 5 — repeated work on the same data

Input: `taxi_1m.parquet`. Same Task 1 aggregation, run 5 times per condition, same
session/connection throughout (never restarted):

| Run | Spark uncached | Spark cached | DuckDB |
|---|---|---|---|
| 1 | 1.853s | 0.489s | 0.0124s |
| 2 | 0.450s | 0.230s | 0.0026s |
| 3 | 0.261s | 0.201s | 0.0024s |
| 4 | 0.277s | 0.234s | 0.0024s |
| 5 | 0.239s | 0.185s | 0.0022s |
| **Median** | **0.277s** | **0.230s** | **0.0024s** |

Spark cache build (`.cache()` + `.count()` to force materialization, timed separately, not one of
the 5 query runs): **1.974s**.

**Do later runs get faster, and why?** Yes, dramatically, in every condition — but the sharpest
drop happens between run 1 and run 2 *even in the uncached condition* (1.853s → 0.450s, a 4.1x
drop) where Spark never calls `.cache()`/`.persist()` at all. `taxi_1m.parquet` is only ~20MB, and
this machine's NVMe SSD reads sequentially at GB/s — a cold physical read of that file should take
low tens of milliseconds, nowhere near the ~1.4s of the observed gap, so OS-level disk-page
caching can only be a minor contributor here, not the main story (unlike a much larger working
set, where it would dominate). The bigger, better-documented effect is Spark's own per-session
"cold start" cost that has nothing to do with the file: Spark compiles each physical plan's
whole-stage-codegen Java source (via Janino) into bytecode the first time it runs, and the JVM
then JIT-compiles the hot methods from bytecode to native code only after they've executed a few
times — both are one-time-per-session costs paid on run 1 of a given query shape, not something a
fresh disk read triggers. Since runs 2-5 reuse the exact same DataFrame lineage/physical plan, they
skip both of those costs and only pay for actual execution. This experiment alone can't cleanly
separate "how much of the run-1 cost is codegen/JIT vs. how much is a cold-cache disk read," but
the file-size-vs-observed-gap mismatch rules disk caching out as the dominant factor. Explicit
Spark `.cache()` narrows the remaining gap further (uncached median 0.277s vs cached median
0.230s, ~17% faster) because it keeps the already-filtered/deserialized in-memory representation
around, skipping Parquet decode on repeat runs — a real but comparatively small effect next to the
one-time codegen/JIT cost. DuckDB shows the same run-1-vs-rest pattern even more starkly (0.0124s
→ ~0.0023s, a ~5.3x drop): DuckDB has no JVM/codegen-compilation step, so here the likelier
explanation actually is caching — its own buffer manager (and/or the OS page cache) retaining the
small file's pages in memory within the same long-lived connection.

**When is paying to cache justified, and when isn't it?** Caching is worth its cost when the same
dataset will be queried repeatedly within one long-lived session/application and the data fits
comfortably in available memory — e.g. an interactive analytics session where an analyst runs many
different aggregations against the same DataFrame, or a service that answers many requests against
one dataset without restarting. It is not worth it for a one-shot query (the `.cache()` +
materializing `.count()` here cost 1.974s up front — more than 8 uncached query runs at this
data size) or when the working set is much larger than available RAM, where caching either doesn't
help (eviction thrashing) or crowds out memory needed elsewhere.

## 7. Task 6 — choose the tool

| # | Situation | Choice | Reasoning |
|---|---|---|---|
| A | 5GB Parquet on a 16GB RAM laptop, 8 SQL aggregation/filter queries, data stays local | **DuckDB** | Fits comfortably in RAM with headroom to spare; columnar Parquet + repeated SQL aggregation/filter is exactly DuckDB's strength (Task 2 showed 3.3x from projection pushdown alone), and the whole workload stays on one machine so there's no case for a cluster. Eight queries against the same file also means embedded, low-startup execution wins repeatedly (Task 5: DuckDB's per-run cost after the first was ~2.4ms). |
| B | 20TB of immutable logs already distributed across hundreds of machines, one fault-tolerant nightly batch summary | **MapReduce** | Data locality already exists (don't move 20TB to compute it elsewhere) and the workload is exactly what the MapReduce model targets: partition data that's already spread across machines, run a single map/shuffle/reduce batch job, tolerate individual node failures overnight without restarting the whole job. This is about the MapReduce *programming model* on a real cluster — nothing here is claimed from this assignment's local `mrjob` timings, which explicitly must not be read as cluster performance (Section 1/19). |
| C | Multi-stage pipeline: repeated joins on large distributed datasets, feature transforms, ML training on a cluster | **Spark** | Multi-stage, *iterative* workloads (repeated joins, transforms, then ML training that revisits the same data across epochs) are precisely why Spark was built after MapReduce — it keeps intermediate results in memory across stages (`.cache()`/`.persist()`, as in Task 5) instead of writing to disk between every MapReduce job, and its MLlib integration covers the training stage natively on the same cluster. |
| D | 30GB CSV on a 32GB RAM workstation, 5 simple aggregates, no cluster available | **DuckDB** | No cluster exists, so Spark's distributed machinery buys nothing here — it would just add JVM/scheduling overhead for a single-machine problem, the same way its local-mode fixed overhead cost more than DuckDB's at every size tested in Task 1/Task 4. DuckDB is built for exactly this: an embedded single-machine engine that streams/spills for larger-than-comfortable-memory data rather than requiring everything to fit in RAM at once, so it handles a 30GB file on 32GB RAM more gracefully than an all-in-memory approach would. |
| E | 2GB dataset fits easily on a laptop; colleague wants a Spark cluster "because this is Big Data" | **DuckDB** (reject the Spark cluster) | This is the anti-pattern the assignment explicitly warns against: bigger-sounding tooling isn't better tooling once the tool no longer determines the outcome (Section 19). A 2GB dataset is trivial single-machine data — every measured task in this assignment showed Spark's local-mode fixed overhead (JVM/session startup, per-task scheduling) costing more than DuckDB's at these small-to-medium sizes; standing up an actual cluster for 2GB only adds real infrastructure and operational cost for zero benefit. |
| F | 200GB, but no info on format, query type, memory, storage, or whether it's already distributed | **Insufficient information** | Every factor this assignment's own experiments showed to matter is unknown here: file format decides whether column pruning/predicate pushdown is even possible (Task 2); available memory/storage decides whether 200GB fits on one machine at all (Task 5's caching discussion); and whether the data is already distributed decides whether moving it to a single machine is even feasible, let alone sensible (Task 3's broadcast-vs-shuffle reasoning). Picking a tool here would be guessing, not reasoning from the workload. |
