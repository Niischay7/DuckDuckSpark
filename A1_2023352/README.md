# Choosing the Right Big-Data Tool — MapReduce vs Apache Spark vs DuckDB

Individual graded assignment | Weight: 10% of the course grade
Student ID: `2023352`

## Problem statement

This is a controlled experiment, not a benchmark of production clusters. Comparable analytical
tasks are solved with three systems — **MapReduce** (via `mrjob`, local runner), **Apache Spark**
(PySpark DataFrames, local mode), and **DuckDB** (SQL over CSV/Parquet) — measuring what actually
happens on one physical machine, inspecting execution behavior (mapper/reducer boundaries, Spark
physical plans, DuckDB `EXPLAIN` output), and justifying which tool is appropriate for different
scenarios.

**Central question:** For this data, this computation, this hardware and this workload, which
system is the appropriate choice?

The goal is to reason from observed behavior — file format, data movement, startup overhead,
caching, single-machine vs distributed execution — rather than from claims like "Spark is faster"
or "DuckDB is faster." A local `mrjob` run is used only to learn the MapReduce *model*; its timing
must never be read as the performance of a real Hadoop cluster. Likewise, Spark runs in local mode
here — this is about reasoning from what's observed, not benchmarking production clusters.

## Dataset

January 2026 NYC Yellow Taxi Trip Records (NYC TLC), plus the TLC taxi-zone lookup table. Four
deterministic samples (first N rows, file order, **no random sampling, no reordering**) are
generated in both CSV and Parquet:

| Dataset | Rows | Formats | Used for |
|---|---|---|---|
| `taxi_100k` | 100,000 | CSV + Parquet | Task 1, Task 4 |
| `taxi_500k` | 500,000 | CSV + Parquet | Task 4 |
| `taxi_1m` | 1,000,000 | CSV + Parquet | Task 1, Task 4, Task 5 |
| `taxi_2m` | 2,000,000 | CSV + Parquet | Task 2, Task 3, Task 4 |

**Raw data is not included in the submission ZIP.** `yellow_tripdata_2026-01.parquet`
(3,724,889 rows) and `taxi_zone_lookup.csv` live in `data/` alongside the generated samples —
exclude that whole folder when packaging `A1_<student_id>.zip`.
The 8 sample files (4 sizes × CSV/Parquet) have been generated there already via DuckDB's Python
API (no `duckdb` CLI is installed — `prepare_data.sql` is run through `duckdb.connect().execute()`
instead) and every row count has been verified against the required values:

| File | Rows | Status |
|---|---|---|
| taxi_100k.{csv,parquet} | 100,000 | ✅ verified |
| taxi_500k.{csv,parquet} | 500,000 | ✅ verified |
| taxi_1m.{csv,parquet} | 1,000,000 | ✅ verified |
| taxi_2m.{csv,parquet} | 2,000,000 | ✅ verified |

To regenerate from scratch: place the two raw files in `data/`, then from that folder run
`data_prep/prepare_data.sql` through DuckDB (Python API, since no CLI is installed):

```bash
cd data
python -c "import duckdb; duckdb.connect().execute(open('../data_prep/prepare_data.sql').read())"
```

## Repository structure

```
A1_<student_id>/
├── README.md
├── data_prep/
│   └── prepare_data.sql      # generates the 4 fixed CSV+Parquet samples via DuckDB
├── mapreduce/
│   └── task1.py               # mrjob MapReduce aggregation (Task 1 / reused for Task 4)
├── spark/
│   ├── task1.py                # PySpark aggregation (Task 1 / Task 4)
│   ├── task2.py                # PySpark Parquet filter + projection (Task 2)
│   ├── task2_explain.txt       # df.explain(mode="formatted") output
│   ├── task3.py                # PySpark join with zone lookup (Task 3)
│   └── task5.py                # PySpark caching experiment (Task 5)
├── duckdb/
│   ├── task1.sql                # DuckDB aggregation (Task 1 / Task 4)
│   ├── task2.sql                # DuckDB Parquet filter + projection (Task 2)
│   ├── task2_explain.txt        # EXPLAIN output
│   ├── task3.sql                # DuckDB join with zone lookup (Task 3)
│   └── task5.sql                # DuckDB repeated-query experiment (Task 5)
├── results/
│   ├── timings.csv              # every measured run, one row each, full machine config repeated
│   ├── scaling_plot.png         # Task 4 scaling chart (rows vs median seconds, 3 systems)
│   └── errors.txt               # include only if an error/timeout needs explanation
├── ai/
│   └── ai_usage.md              # verbatim AI prompts + review time per task
├── report/
│   └── observations.pdf         # max 2-page report
└── scripts/                     # needed to actually run duckdb/*.sql (no duckdb CLI installed)
    ├── bench_utils.py            # shared machine-config + timing/CSV helpers, imported by run_task*.py
    ├── run_task1.py               # times duckdb/task1.sql + mrjob for Task 1, cross-checks all 3 systems
    ├── run_task2.py               # times duckdb/task2.sql for Task 2
    ├── run_task3.py               # times duckdb/task3.sql for Task 3, cross-checks against Spark
    ├── run_task4.py               # Task 4 scaling sweep (100k/500k/1m/2m x 3 systems) - only implementation
    ├── run_task5.py               # times duckdb/task5.sql for Task 5
    └── plot_task4.py              # rebuilds results/scaling_plot.png from timings.csv
```

This ZIP tree is exactly what gets packaged — `scripts/` is included (minus `build_report.py`)
because Task 4 has no other implementation and the DuckDB tasks can't be executed without it (no
`duckdb` CLI installed). Everything below stays out of the ZIP as working/dev material only:
`plan.md` (task roadmap, not a deliverable), `viva_prep.md` and `commands.md` (rehearsal notes),
`report/observations_source.md` (the working draft `observations.pdf` was laid out from),
`spark/task3_explain.txt` (Task 3 asks to *inspect* the plan for broadcast-join evidence, but only
Task 2's explain files are required in the ZIP), and `scripts/build_report.py` (rebuilds
`report/observations.pdf` from `report/observations_source.md` — not needed to demo Tasks 1-5,
since the PDF is already included). `poppler` (`pdftoppm`) was installed via Homebrew purely to
visually spot-check the rendered PDF locally during development — not a code dependency of anything
submitted. All of this excluded material is also copied into `viva_reference/` at the project root
for quick lookup before the viva.

See `plan.md` for the full phase-by-phase task breakdown, current status, and the list of
topics/technologies in play.

## Setup

```bash
python -m pip install mrjob pyspark duckdb pandas pyarrow matplotlib setuptools
```

(`setuptools` is required on Python 3.12+ so that mrjob's `distutils` import resolves — see below.)

A project-local virtualenv is used (`.venv/`, built on Homebrew Python 3.12 — the system's default
Python 3.14 is too new for current PySpark/mrjob wheels). Activate it before running anything:

```bash
source .venv/bin/activate
```

PySpark also needs Java; the system had none, and the newest available Homebrew JDK (26) is too
new for Spark's internal `Unsafe`/`Platform` code, so OpenJDK 17 (LTS) was installed instead and
must be put on `PATH`/`JAVA_HOME` before running any Spark script:

```bash
export JAVA_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
```

Exact versions installed and verified working:

| Package | Version |
|---|---|
| Python | 3.12.14 |
| mrjob | 0.7.4 |
| PySpark | 4.2.0 |
| DuckDB | 1.5.5 |
| pandas | 2.3.3 (pinned `<3.0.0` — PySpark 4.2.0 doesn't yet fully support pandas 3.x) |
| pyarrow | 25.0.1 |
| matplotlib | 3.11.1 |
| Java (for Spark) | OpenJDK 17.0.20.1 |

mrjob 0.7.4 imports the stdlib `distutils` module, which was removed in Python 3.12. `setuptools`
is installed in the venv to provide a compatibility shim (`import distutils` then resolves to
`setuptools/_distutils`) — no code changes needed, just `pip install setuptools` in the venv.

## Reproduction commands

All timed runs follow the same protocol: SparkSession/DuckDB connection started before the timed
region, one unrecorded warm-up, then 3 (or 5 for Task 5) recorded runs, wall-clock measured from
submitting the operation to full result materialization. GPU acceleration is not used for any
measured task.

```bash
# Task 1 — same aggregation, three systems (input: data/taxi_1m.csv). Run from project root.
python mapreduce/task1.py data/taxi_1m.csv        # one MRJob run; wrap in scripts/run_task1.py for timing
python spark/task1.py                             # self-timed: warm-up + 3 runs, logs to results/timings.csv
python scripts/run_task1.py                       # full Task 1 harness: times duckdb+mrjob, re-runs spark,
                                                    # cross-checks all three result sets, writes timings.csv

# Task 2 — Parquet filter + projection (input: data/taxi_2m.parquet). Run from project root.
python spark/task2.py          # both queries, self-timed, writes spark/task2_explain.txt
python scripts/run_task2.py    # DuckDB both queries, timed, writes duckdb/task2_explain.txt

# Task 3 — join with zone lookup (inputs: data/taxi_2m.parquet, data/taxi_zone_lookup.csv)
python spark/task3.py          # self-timed, writes spark/task3_explain.txt (broadcast-join check)
python scripts/run_task3.py    # DuckDB timed + cross-checked against Spark's result

# Task 4 — scaling experiment (100k/500k/1m/2m rows × 3 systems × 3 runs)
python scripts/run_task4.py    # reuses task1 logic per dataset size, writes timings.csv
python scripts/plot_task4.py   # builds results/scaling_plot.png from timings.csv

# Task 5 — repeated work on the same data (input: data/taxi_1m.parquet)
python spark/task5.py          # uncached 5x + cache-build + cached 5x, self-timed
python scripts/run_task5.py    # DuckDB, single connection, 5 timed runs
```

Re-running a harness appends new rows to `results/timings.csv` rather than replacing old ones —
reset to just the header (`head -1 results/timings.csv > /tmp/h.csv && mv /tmp/h.csv
results/timings.csv`) before a clean final data-collection pass.

## Machine configuration

Recorded once, repeated in every row of `results/timings.csv`.

| Field | Value |
|---|---|
| OS | macOS 26.5.1 (build 25F80) |
| CPU model | Apple M5 |
| CPU base clock (GHz) | NA — Apple Silicon does not expose a base clock via `sysctl`/`system_profiler`; not guessed |
| CPU physical cores | 10 (4 performance + 6 efficiency) |
| CPU logical processors | 10 (no SMT/hyperthreading on Apple Silicon) |
| RAM (GB) | 16 |
| Storage size (GB) | 512 (nominal; APFS container reports 494.33 GB usable) |
| Storage type | NVMe SSD (internal Apple SSD controller, NVMe protocol over Apple Fabric) |
| GPU model | Apple M5 integrated GPU (8-core) |
| GPU clock (MHz) | NA — not exposed by macOS on Apple Silicon |
| GPU memory (GB) | NA — unified memory architecture, no dedicated VRAM to report |

## Status

Phases 0–10 are done — see `plan.md` for full detail. `A1_2023352.zip` has been packaged at the
project root with the exact tree above, and `viva_reference/` holds copies of everything left out
of it for lookup before the viva.

## Generative AI usage

This submission's implementation code was written by Claude Code in an interactive session; see
`ai/ai_usage.md` for the per-task entries (`A1`–`A8`), each with its verbatim prompt, review time,
and verification notes. Every graded file containing AI-drafted code carries a `# AI-ASSISTED: <id>`
(or `-- AI-ASSISTED: <id>` for `.sql`) comment near the top, pointing at the specific entry that
covers it: `mapreduce/task1.py` → A1, `spark/task1.py` and `duckdb/task1.sql` → A2, `spark/task2.py`
and `duckdb/task2.sql` → A3, `spark/task3.py` and `duckdb/task3.sql` → A4, `spark/task5.py` and
`duckdb/task5.sql` → A6. The same marker convention is carried into the dev-only `scripts/`
harnesses even though they're outside the graded ZIP, for the same reason: `run_task1.py` → A1, A2;
`run_task2.py` → A3; `run_task3.py` → A4; `run_task4.py` and `plot_task4.py` → A5; `run_task5.py` →
A6; `bench_utils.py` → A5, A9 (the original timeout logic, plus the later ERROR-path addition);
`build_report.py` → A8.
