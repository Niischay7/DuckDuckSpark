# Viva prep — the "why" behind every choice

Not part of the graded submission (same status as `plan.md`/`commands.md`) — this is for you to
study before the viva. Two parts: (1) why we made each technical choice, and (2) direct rehearsal
answers to the exact prompt list the assignment brief gives in Section 17.

---

## Part 1 — Why we chose what we chose

### Why DuckDB for Tasks 1, 2, 3, 5 (and it wins Task 4 too)

DuckDB is an **embedded, single-process, vectorized** SQL engine — it runs inside your Python
process, no separate server, no JVM to boot. "Vectorized" means it processes a column of values in
a tight batched loop, not one row/one Python object at a time. That's *why* it was fastest in
almost everything we measured: there's no framework startup cost to pay before your query even
starts, and no per-task scheduling overhead once it's running, because there's nothing being
scheduled across workers — it's all one process. It can also query CSV/Parquet files directly
(`read_csv`/`read_parquet`) without a separate "load" step, and for Parquet it automatically pushes
column selection and filters down into the file scan (see Task 2's `READ_PARQUET` plan node).

### Why Spark for Task 3's join reasoning and predicted for Task 6-C

Spark's advantage isn't raw speed on one laptop — it's the ability to *distribute* the same
DataFrame/SQL program across many machines without you rewriting it, plus `.cache()`/`.persist()`
so a multi-stage pipeline (join → transform → train, repeated across ML epochs) doesn't re-read
from disk every stage the way separate MapReduce jobs would. Its Catalyst optimizer also makes
join-strategy decisions for you (see below) — we didn't write "use a broadcast join" anywhere;
Spark decided that on its own from the size of the smaller table.

### Why MapReduce/mrjob only for Task 1, and only as a design (not code) for Task 3

The assignment restricts Task 3 to Spark + DuckDB on purpose — hand-writing a raw MapReduce join
would mean manually implementing what Spark's optimizer does automatically (map-side/broadcast join
for a small lookup table), which teaches you the *concept* better as a written design than as more
boilerplate mapper/reducer code. Task 1 uses real mrjob code specifically to make you feel the
difference between a declarative `GROUP BY` and manually splitting the same logic into an explicit
mapper (emit one key/value per row) and reducer (accumulate across everything routed to that key).

### Why an explicit Spark schema (`StructType`) instead of `inferSchema=True`

Schema inference makes Spark read (or sample) the whole file *once just to guess types* before your
real query even starts — that's an extra, hidden pass that would have inflated every timing we
measured and made "Spark vs DuckDB" comparisons less fair, since DuckDB's `read_csv` auto-detects
types cheaply as part of a single pass. Declaring the schema up front means every timed run is
purely "read + filter + aggregate," nothing else.

### Why OpenJDK 17 specifically, not the newest JDK we could install

We first installed the newest available JDK (26) and Spark crashed on startup
(`ClassNotFoundException: jdk.internal.ref.Cleaner`, inside Spark's low-level `Unsafe`/`Platform`
memory-management code). Spark 4.x's internals were written against APIs from older JDK internals
that newer JDK releases have since relocated or removed. JDK 17 is a long-term-support release from
the era Spark 4.x actually targets, so we installed it *alongside* the newer JDK (both still on this
machine) and pointed `JAVA_HOME` at 17 specifically for anything Spark-related.

### Why `setuptools` had to be installed for mrjob

mrjob imports the standard-library `distutils` module. Python 3.12 removed `distutils` from the
standard library entirely (it was deprecated for a few versions before that). `setuptools` ships a
copy of `distutils` and, once installed, transparently makes `import distutils` work again — so
mrjob didn't need any code changes, just that one extra package in the venv.

### Why we reused one SparkSession across all four Task 4 dataset sizes (didn't restart Spark per size)

If we restarted Spark for every dataset size, JVM/SparkSession startup cost would be baked into
*every single measurement* as a hidden, roughly-constant addition — you couldn't tell how much of
the growth from 100K→2M rows was really about the data vs. just noise from repeated startup. Starting
the session once, before the whole sweep, isolates what we actually want to observe: how each
system's *query execution* scales with row count, not its startup cost.

### Why the 900-second timeout uses `signal.alarm` (SIGALRM)

The protocol requires that a single run which exceeds 900s be aborted, recorded as `TIMEOUT_900`,
and the combination not retried. `signal.alarm` is a standard-library way to interrupt a blocking
Python call after N seconds from inside the same single-threaded script, with no extra dependency
— appropriate since we never actually needed it (nothing came close to 900s), so it only needed to
be correct, not fast or fancy.

### Why we corrected our own explanation mid-way through Task 5

Our first draft attributed the big run-1-vs-later-runs speedup to OS-level disk page caching. Before
finalizing that in the report, we checked it against the actual file size: `taxi_1m.parquet` is only
~20MB, and this machine's NVMe SSD reads sequentially at GB/s — a **cold** read of a 20MB file
should take low tens of milliseconds, not the ~1.4 seconds we actually saw between run 1 and run 2.
That mismatch is why we changed the explanation to Spark's own one-time-per-session cost: compiling
generated Java code (`whole-stage codegen`, via Janino) and JVM JIT warm-up, both of which only
happen once per query *shape* per session, not something a fast disk read would explain. Good habit
for the viva: always sanity-check a timing explanation against a physically plausible number before
committing to it.

### Why the report PDF was built with matplotlib instead of pandoc/LaTeX

Neither `pandoc` nor `wkhtmltopdf` nor `weasyprint` was installed on this machine, and installing a
whole LaTeX toolchain for a 2-page report felt like overkill. `matplotlib` was already a *required*
package for this assignment (it's what makes the scaling plot), and its `PdfPages` can lay out
multi-page PDFs directly — so building the report with it added zero new dependencies.

### Why most of `scripts/` *is* part of the submitted ZIP after all

Since no `duckdb` CLI is installed locally, every DuckDB `.sql` file needs a small Python driver
(`duckdb.connect().execute()`) to actually run it — without that driver, `duckdb/*.sql` are just
inert text at demo time. Task 4 is even more dependent on `scripts/`: it has no implementation
anywhere else, only `scripts/run_task4.py` + `scripts/plot_task4.py`. So once "submit everything
needed to run the demo, excluding the dataset" became an explicit requirement, `bench_utils.py`,
`run_task1.py`–`run_task5.py`, and `plot_task4.py` were added into the ZIP. `scripts/build_report.py`
is the one script still left out — it only rebuilds the already-included `observations.pdf`, so it
isn't needed to demo Tasks 1–5.

---

## Part 2 — Rehearsal answers to the assignment's own viva prompt list (Section 17)

**"Change `PULocationID` from 161 to another value and predict the effect before running."**
The fixed filter in Task 2/3 is `PULocationID = 161`. Changing it changes *how many* rows match
(161 = Midtown Center happens to be a very high-fare zone — see Task 3's #3 result, Midtown Center
is Manhattan's #3 pickup zone by total fare) — a different zone could match far fewer or more rows.
The **query plan shape doesn't change at all** (still filter+projection pushed to the scan in both
engines) — only the row count and the actual timing scale with it, roughly proportionally to how
many rows match the new filter.

**"Change the fare threshold from 30.00 to 50.00."**
A stricter filter (`fare_amount > 50` instead of `> 30`) matches *fewer* rows, so both queries would
run at least as fast, likely faster — the scan/filter mechanics (pushdown) are identical, only
selectivity changes. To predict roughly how much faster you'd want to know what fraction of the
current 6,735 matching rows have `fare_amount > 50` too, which would need a quick query to check.

**"Add `Borough` to an aggregation after the lookup join."**
This is exactly Task 3's structure — after joining `PULocationID = LocationID`, `Borough` is one of
the two `GROUP BY` keys already (`GROUP BY Borough, Zone`). Adding it to a *different* aggregation
(e.g. Task 1's per-`PULocationID` aggregation) would mean joining to the lookup table first, then
grouping by `Borough` (and/or `PULocationID`) instead of `PULocationID` alone.

**"State the key/value emitted by the MapReduce mapper, and what reaches the reducer."**
Mapper key = `PULocationID` (int). Mapper value = `fare_amount` (float) for that one trip. What
crosses the shuffle: every `(PULocationID, fare_amount)` pair from every mapper, grouped by key —
each reducer call receives one `PULocationID` plus an iterator over every `fare_amount` value routed
to it. The reducer accumulates a running count and sum to compute the average (there's no built-in
`AVG` in raw MapReduce — you have to do it yourself, which is exactly the "conceptual plumbing"
DuckDB and Spark hide behind `AVG()`/`.avg()`).

**"Identify a Spark stage/operation that causes data movement."**
Two good answers, from Task 3's actual plan (`spark/task3_explain.txt`): the `BroadcastExchange`
(sends the small 265-row lookup table to every executor — data movement, but a small, one-time
amount), and the `Exchange` (hash-repartitions by `Borough, Zone` for the post-join aggregation —
this is the real shuffle, moving partial aggregates between partitions so matching keys land
together before the final `HashAggregate`).

**"Explain a projection, filter, scan or join line in an execution plan."**
From `duckdb/task2_explain.txt`, Query B's `READ_PARQUET` node lists `Projections: fare_amount,
tpep_pickup_datetime, tpep_dropoff_datetime, trip_distance` — this means DuckDB decided, at the
scan itself, to only read those 4 columns' bytes off disk, not all 20; that's column pruning pushed
all the way to the file format's I/O layer, which is only possible because Parquet stores columns
separately (a row-oriented format like CSV couldn't do this).

**"Explain one AI-assisted code block and describe what you verified before using it."**
Every graded file has an `# AI-ASSISTED: <id>` marker pointing at the specific entry in
`ai/ai_usage.md` (A1–A9) that covers it — not one blanket entry, so check the marker in the actual
file you're asked about. Good example to walk through: `mapreduce/task1.py`'s mapper (marked `A1`)
— verified by running it on a small slice of the CSV first and eyeballing the output before
trusting it on the full 1M rows, then cross-checking its full-file output against DuckDB's and
Spark's results programmatically (all `PULocationID` groups agreed exactly on count, and to <1e-6
on average fare). Another good one if asked about a *design* decision rather than a bug-prone
block: `spark/task1.py` (marked `A2`) — the explicit `StructType` schema, verified by timing
`inferSchema=True` vs. the explicit schema back to back and confirming inference was consistently
slower by roughly the same margin every run, matching the "extra scan" explanation.

**"Predict what will happen to runtime if the input size becomes substantially larger."**
Based on Task 4's actual measured curves: mrjob would keep scaling roughly linearly (it already
does, ~7.5µs/row) — at, say, 20M rows that's over 2.5 minutes, purely from single-process per-record
Python overhead with no parallelism locally. Spark would keep growing a bit faster than DuckDB in
relative terms (its per-task scheduling overhead doesn't disappear), but on a real cluster (not
local mode) Spark would eventually win by actually spreading the row-processing work across
machines — something neither DuckDB (single machine only) nor local mrjob can do. DuckDB would stay
fast until the dataset stops fitting comfortably in RAM, at which point it has to spill to disk and
its nearly-flat curve would start climbing.
