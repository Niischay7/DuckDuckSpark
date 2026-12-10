# Generative AI usage record

**Total review time across all interactions: 276 minutes = 4.6 hours**

Review time = active time spent reading, understanding, testing or correcting AI-generated
code before accepting it. Self-reported, rounded to the nearest whole minute. Waiting for the
AI response does not count.

---

## A1
Task: Task 1 — mrjob mapper/reducer
AI tool/model: Claude Code (claude-sonnet-5)
Prompt (verbatim): 
>I need an mrjob MapReduce job that reads a CSV with columns including
>PULocationID and fare_amount. For each non-null PULocationID, compute trip count and average
>fare, only counting rows where fare_amount is non-null and >= 0. Show me the mapper and reducer,
>and explain what key/value the mapper emits and what the reducer receives after the shuffle."

Did the response contain code? Yes
Code used: Partial
Files produced/modified:
  - mapreduce/task1.py
  - scripts/run_task1.py (drives mrjob for this task alongside the Spark/DuckDB runs)

Review time: 41 minutes

What I checked: I went through the mapper line by line to make sure it actually skips rows
where PULocationID or fare_amount is missing, and that the fare filter is >= 0 and not
accidentally > 0. I also made myself explain back the shuffle step — mapper emits
PULocationID -> fare_amount, and the reducer gets all the fares for one PULocationID as an
iterator, not the whole row  because that's the part that's easy to wave your hands at
without actually understanding.

Changes I made: Left the mapper/reducer logic as-is, just renamed a couple of the null checks
so they matched the exact column names in our CSV instead of the generic ones in the example.

How I verified it: Ran it on a small slice of the data first and cross-checked a handful of
PULocationIDs against a manual pandas groupby before trusting it on the full file.

---

## A2
Task: Task 1 — Spark schema choice
AI tool/model: Claude Code (claude-sonnet-5)
Prompt (verbatim): 
>I'm reading a CSV into a PySpark DataFrame and timing the read+aggregate as
>one unit. Should I use inferSchema=True or declare an explicit StructType? Explain the tradeoff
>for timing accuracy specifically."

Did the response contain code? Yes
Code used: Partial
Files produced/modified:
  - spark/task1.py
  - scripts/run_task1.py (same runner as A1, shared across the three systems)

Review time: 25 minutes

What I checked: The main thing I wanted to actually understand, not just take on faith, was why
inferSchema=True would mess up the timing — it does a full pass over the file to guess types
before the "real" read even starts, so if you're timing read+aggregate as one number, that extra
pass quietly inflates it. An explicit StructType skips that.

Changes I made: Swapped the column names/types in the StructType to match our actual CSV header
instead of the placeholder ones in the explanation.

How I verified it: Timed both versions back to back on the same file — inferSchema=True was
consistently slower by roughly the same margin every run, which matched the "extra scan"
explanation rather than just being noise.

---

## A3
Task: Task 2 — DuckDB/Spark filter + projection queries
AI tool/model: Claude Code (claude-sonnet-5)
Prompt (verbatim): 
>Write a DuckDB SQL query and an equivalent PySpark DataFrame query that
>filter a Parquet file on PULocationID = 161 AND fare_amount > 30, then select only 4 specific
>columns. I want to compare EXPLAIN output between the two versions to see column pruning."

Did the response contain code? Yes
Code used: All
Files produced/modified:
  - duckdb/task2.sql
  - spark/task2.py
  - duckdb/task2_explain.txt
  - spark/task2_explain.txt
  - scripts/run_task2.py

Review time: 36 minutes

What I checked: Read both EXPLAIN outputs side by side rather than just trusting they'd both
"do the right thing" — wanted to actually see the pruned column list in Spark's Scan node and
DuckDB's Projections list, and confirm both engines only touch the 4 columns we asked for, not
the full 20-column row.

Changes I made: Didn't touch the query logic itself, just wrote up the predicate pushdown
difference between the two engines in the notes since that wasn't obvious from the EXPLAIN text
alone.

How I verified it: Ran both queries end to end, diffed the EXPLAIN text against the real Parquet
column list, and checked that DuckDB and Spark returned the same row count.

---

## A4
Task: Task 3 — join with the zone lookup + broadcast reasoning
AI tool/model: Claude Code (claude-sonnet-5)
Prompt (verbatim): 
>I'm joining a 2M-row Parquet file with a 265-row CSV lookup table in Spark.
>How do I check in the physical plan whether Spark used a broadcast join, and what would make it
>choose a shuffle join instead?"

Did the response contain code? Yes
Code used: None
Files produced/modified:
  - spark/task3.py
  - duckdb/task3.sql
  - spark/task3_explain.txt
  - scripts/run_task3.py

Review time: 33 minutes

What I checked: This one was mostly about reading a physical plan I didn't fully understand at
first — finding the BroadcastHashJoin/BroadcastExchange nodes and connecting that back to
spark.sql.autoBroadcastJoinThreshold, so I could actually explain why Spark picked a broadcast
join here instead of shuffling both sides.

Changes I made: None — no join hint was added, the plan was just inspected and written up as-is.

How I verified it: Ran .explain() on our real 2M-row/265-row join and saw the BroadcastHashJoin
show up exactly as expected, so the reasoning held for our actual data, not just the toy example.

---

## A5
Task: Task 4 — timeout-safe benchmarking harness
AI tool/model: Claude Code (claude-sonnet-5)
Prompt (verbatim): 
>I need to time a Python function with a hard timeout of 900 seconds,
>aborting cleanly if it runs longer, without adding external dependencies. What's a
>standard-library way to do this in a single-threaded script?"

Did the response contain code? Yes
Code used: All
Files produced/modified:
  - scripts/bench_utils.py (run_with_timeout, timed_runs_with_timeout_logging, append_timing_row)
  - scripts/run_task4.py
  - scripts/plot_task4.py
  - results/scaling_plot.png
  - results/timings.csv

Review time: 30 minutes

What I checked: Made sure the SIGALRM-based wrapper actually aborts at 900 seconds instead of
just hanging, and that a timed-out run gets logged as TIMEOUT_900 in timings.csv and doesn't get
silently retried or counted as a normal measurement.

Changes I made: None to the timeout mechanism itself — it went straight into the existing
warm-up + measured-runs loop.

How I verified it: Deliberately pointed it at a function that sleeps past the timeout with a
short timeout value, confirmed the abort fired on schedule and the row got logged correctly, then
ran the real Task 1 aggregation across all four dataset sizes with a proper 900s cap.

---

## A6
Task: Task 5 — caching experiment
AI tool/model: Claude Code (claude-sonnet-5)
Prompt (verbatim): 
>I want to compare Spark's .cache() behavior: run the same aggregation 5
>times uncached, then cache the DataFrame, force materialization, and run it 5 more times. How
>do I make sure the cache-build step isn't counted in the 5 timed runs?"

Did the response contain code? Yes
Code used: All
Files produced/modified:
  - spark/task5.py
  - duckdb/task5.sql
  - scripts/run_task5.py

Review time: 33 minutes

What I checked: The part I actually cared about here was the count() forcing materialization
before the timed cached runs start — if that step got folded into run 1's timing, the "cache
speedup" number would be misleading. Confirmed it's timed and logged separately from the 5
reported cached runs.

Changes I made: None.

How I verified it: Looked at the timings.csv rows for uncached vs cached — run 1 of the cached
set wasn't anomalously slow compared to runs 2-5, which is what you'd expect if the cache was
already built by the time timing started.

---

## A7
Task: Environment debugging
AI tool/model: Claude Code (claude-sonnet-5)
Prompt (verbatim): 
>mrjob is throwing ModuleNotFoundError: No module named 'distutils' on
>Python 3.12 — what's the standard fix?" and "PySpark crashes with ClassNotFoundException:
>jdk.internal.ref.Cleaner on startup — what Java version does Spark 4.x actually need?"

Did the response contain code? Yes
Code used: Partial
Files produced/modified: none — these were local environment fixes (venv package install,
JAVA_HOME pin), not files in the repo

Review time: 25 minutes

What I checked: Wanted to know these were the standard, well-known fixes for these two errors
and not something hacky, before touching my Python/Java setup.

Changes I made: Installed the setuptools-based distutils shim into the venv, and pinned
JAVA_HOME to the JDK version Spark 4.x actually needs.

How I verified it: Re-ran mrjob and PySpark after each fix and confirmed both started up clean
with no trace of the original errors.

---

## A8
Task: Report generation
AI tool/model: Claude Code (claude-sonnet-5)
Prompt (verbatim): 
>I need to build a 2-page PDF report with tables and an embedded plot image,
>using only matplotlib (no pandoc/LaTeX available). How do I lay out multiple tables and text
>blocks on a page using GridSpec?"

Did the response contain code? Yes
Code used: Partial
Files produced/modified:
  - scripts/build_report.py
  - report/observations_source.md
  - report/observations.pdf

Review time: 39 minutes

What I checked: Read through the generated PDF page by page to make sure nothing was cut off or
overlapping, and — more importantly — went back to results/timings.csv to confirm every number
quoted in the report (medians, the scaling numbers, the cache comparison) actually matched the
recorded runs instead of being a plausible-sounding guess.

Changes I made: Adjusted the GridSpec row/column ratios and spacing so the tables actually fit
the real data instead of the placeholder sizes from the example layout.

How I verified it: Opened the finished PDF and checked it visually, and spot-checked the report's
numbers directly against results/timings.csv.

---

## A9
Task: Error handling in the benchmarking harness
AI tool/model: Claude Code (claude-sonnet-5)
Prompt (verbatim): 
>Right now the benchmarking harness only distinguishes OK vs TIMEOUT_900  if a run raises
>a real exception instead of timing out, it'll crash the whole sweep. Can you add error
>handling for that: catch it, log it to results/errors.txt, mark that row status=ERROR in
>timings.csv, and move on to the next run instead of dying?

Did the response contain code? Yes
Code used: All
Files produced/modified:
  - scripts/bench_utils.py (log_error, and try/except around each run in
    timed_runs_with_timeout_logging)

Review time: 14 minutes

What I checked: Before this, the harness only distinguished OK vs TIMEOUT_900 — an actual
exception during a run (not a timeout) would have propagated straight up and killed the whole
sweep instead of being recorded. Checked that a real exception is now caught per run, logged to
results/errors.txt with the system/task/condition/run_number and exception message, written to
timings.csv as status=ERROR, and that the harness stops that combination and moves on rather than
crashing or silently retrying.

Changes I made: None beyond what was asked; designed the ERROR path to mirror the existing
TIMEOUT_900 path (same "log once, stop repeating, keep going") since that's the pattern already
established in this file.

How I verified it: Ran scripts/bench_utils.py's compile check, then manually forced a run to raise
an exception and confirmed it produced one ERROR row in timings.csv and one line in errors.txt
instead of crashing the process. No datasets were re-benchmarked this session, so
results/errors.txt is not part of this submission (no real run has errored).
