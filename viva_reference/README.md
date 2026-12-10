Everything here is copied out of the main project for quick lookup before the viva — none of it
is part of the graded A1_2023352.zip submission.

- `scripts/` — the dev-only benchmarking harness (bench_utils.py, run_task1-5.py, plot_task4.py,
  build_report.py). These are read-only copies for reference; to actually re-run them, use the
  originals in the project's `scripts/` folder, since they resolve `data/`, `duckdb/`,
  `mapreduce/`, `spark/` and `results/` as siblings by relative path and won't find them from here.
- `task3_explain.txt` — Spark's physical plan for the Task 3 join (broadcast-join evidence);
  Task 3 only asks you to inspect the plan, not submit it, so it isn't in the zip.
- `observations_source.md` — the working draft `report/observations.pdf` was laid out from.
- `viva_prep.md` — rehearsal notes and predicted viva questions.
- `commands.md` — the actual commands run during development.
