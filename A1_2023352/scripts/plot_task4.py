"""
Task 4 scaling plot: dataset rows (x) vs median seconds (y), 3 systems on one
chart, from results/timings.csv. Dev-only tooling; produces the required
results/scaling_plot.png deliverable.

Run from the project root: python scripts/plot_task4.py
"""

# AI-ASSISTED: A5 (see ai/ai_usage.md)

import csv
import os
import statistics

import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TIMINGS_CSV = os.path.join(ROOT, "results", "timings.csv")
OUT_PNG = os.path.join(ROOT, "results", "scaling_plot.png")

SYSTEM_STYLE = {
    "duckdb": {"color": "#1f9d55", "marker": "o", "label": "DuckDB"},
    "spark": {"color": "#2563eb", "marker": "s", "label": "Spark"},
    "mapreduce": {"color": "#dc2626", "marker": "^", "label": "MapReduce (mrjob, local)"},
}


def main():
    rows = []
    with open(TIMINGS_CSV) as f:
        for row in csv.DictReader(f):
            if row["task"] == "task4" and row["condition"] == "aggregation":
                rows.append(row)

    by_system_dataset = {}
    for row in rows:
        key = (row["system"], int(row["dataset_rows"]))
        by_system_dataset.setdefault(key, {"times": [], "timeout": False})
        if row["status"] == "TIMEOUT_900":
            by_system_dataset[key]["timeout"] = True
        by_system_dataset[key]["times"].append(float(row["time_seconds"]))

    fig, ax = plt.subplots(figsize=(7, 5))

    for system in ("mapreduce", "spark", "duckdb"):
        dataset_sizes = sorted({rows_ds for (sys_, rows_ds) in by_system_dataset if sys_ == system})
        xs, ys, timeout_xs, timeout_ys = [], [], [], []
        for ds in dataset_sizes:
            entry = by_system_dataset[(system, ds)]
            if entry["timeout"]:
                timeout_xs.append(ds)
                timeout_ys.append(900)
            else:
                xs.append(ds)
                ys.append(statistics.median(entry["times"]))
        style = SYSTEM_STYLE[system]
        if xs:
            ax.plot(xs, ys, color=style["color"], marker=style["marker"], label=style["label"], linewidth=2)
        if timeout_xs:
            ax.scatter(timeout_xs, timeout_ys, color=style["color"], marker="x", s=100,
                       label=f"{style['label']} (TIMEOUT_900)")

    ax.set_xlabel("Dataset rows")
    ax.set_ylabel("Median time (seconds, 3 runs)")
    ax.set_title("Task 4 — Scaling: aggregation on CSV, 100K–2M rows")
    ax.legend()
    ax.grid(True, alpha=0.3)
    ax.set_xticks([100_000, 500_000, 1_000_000, 2_000_000])
    ax.set_xticklabels(["100K", "500K", "1M", "2M"])

    fig.tight_layout()
    fig.savefig(OUT_PNG, dpi=150)
    print(f"Wrote {OUT_PNG}")


if __name__ == "__main__":
    main()
