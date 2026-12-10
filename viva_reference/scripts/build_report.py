"""
Builds report/observations.pdf (max 2 pages) from the findings recorded in
report/observations_source.md, using matplotlib's PdfPages (matplotlib is
already a required package for this assignment - no extra dependency).
Dev-only tooling, not part of the graded submission tree.

Run from the project root: python scripts/build_report.py
"""

# AI-ASSISTED: A8 (see ai/ai_usage.md)

import os
import textwrap

import matplotlib.image as mpimg
import matplotlib.pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT_PDF = os.path.join(ROOT, "report", "observations.pdf")
SCALING_PLOT = os.path.join(ROOT, "results", "scaling_plot.png")

STUDENT_ID = "2023352"
PAGE_SIZE = (8.27, 11.69)  # A4 inches


def add_table(ax, col_labels, rows, col_widths=None, fontsize=7.2, header_color="#2563eb"):
    ax.axis("off")
    tbl = ax.table(cellText=rows, colLabels=col_labels, loc="center", cellLoc="left",
                    colWidths=col_widths)
    tbl.auto_set_font_size(False)
    tbl.set_fontsize(fontsize)
    tbl.scale(1, 1.35)
    for (row, col), cell in tbl.get_celld().items():
        cell.set_edgecolor("#cccccc")
        if row == 0:
            cell.set_text_props(weight="bold", color="white")
            cell.set_facecolor(header_color)
        else:
            cell.set_facecolor("#f7f9fc" if row % 2 == 0 else "white")
    return tbl


def wrapped(text, width=118):
    return "\n".join(textwrap.wrap(text, width=width))


def page1(pdf):
    fig = plt.figure(figsize=PAGE_SIZE)
    gs = fig.add_gridspec(nrows=20, ncols=1, hspace=0.6,
                           left=0.045, right=0.97, top=0.97, bottom=0.02)

    ax_title = fig.add_subplot(gs[0:1, 0])
    ax_title.axis("off")
    ax_title.text(0, 0.8, "Choosing the Right Big-Data Tool: MapReduce vs Spark vs DuckDB",
                  fontsize=13, weight="bold")
    ax_title.text(0, 0.15, f"Student ID: {STUDENT_ID}  |  NYC Yellow Taxi (Jan 2026)  |  "
                            f"Apple M5, 16GB RAM  |  all timings: median of 3 runs, local execution",
                  fontsize=8, color="#444444")

    ax_pred_label = fig.add_subplot(gs[1:2, 0])
    ax_pred_label.axis("off")
    ax_pred_label.text(0, 0.5, "1. Part A predictions (made before any timed run)", fontsize=10, weight="bold")

    ax_pred = fig.add_subplot(gs[2:7, 0])
    pred_rows = [
        ["Aggregate 1M-row CSV by pickup location", "DuckDB", "No JVM/process-spawn overhead; wins on cost at this scale."],
        ["Filter 2M-row Parquet, return 4 columns", "DuckDB", "Both push filter+projection to scan; DuckDB avoids JVM overhead."],
        ["Join 2M taxi rows with small zone lookup", "DuckDB/Spark close", "Lookup is tiny -> broadcast/map-side join is right for both."],
        ["Scale same aggregation 100K to 2M rows", "DuckDB; Spark gap narrows", "mrjob's fixed per-run overhead dominates at every size."],
        ["Repeat same query several times, same data", "DuckDB; cached Spark close", "OS cache + Spark .cache() both help after run 1."],
    ]
    add_table(ax_pred, ["Scenario", "Predicted best", "Reason (compressed)"], pred_rows,
              col_widths=[0.37, 0.20, 0.43], fontsize=6.8)

    ax_plot_label = fig.add_subplot(gs[7:8, 0])
    ax_plot_label.axis("off")
    ax_plot_label.text(0, 0.5, "2. Task 4 scaling plot (100K-2M rows, CSV, 3 systems, median of 3 runs)",
                        fontsize=10, weight="bold")

    ax_plot = fig.add_subplot(gs[8:15, 0])
    ax_plot.axis("off")
    img = mpimg.imread(SCALING_PLOT)
    ax_plot.imshow(img)

    ax_sum_label = fig.add_subplot(gs[15:16, 0])
    ax_sum_label.axis("off")
    ax_sum_label.text(0, 0.5, "3. Summary of median timings (Tasks 1, 2, 3, 5 - Task 4 shown above)",
                       fontsize=10, weight="bold")

    ax_sum = fig.add_subplot(gs[16:20, 0])
    sum_rows = [
        ["Task 1", "aggregation, 1M rows CSV", "0.281s", "0.700s", "7.678s"],
        ["Task 2", "Query A - all 20 columns", "0.041s", "0.476s", "-"],
        ["Task 2", "Query B - 4 columns", "0.012s", "0.207s", "-"],
        ["Task 3", "join + top-5 zones by fare", "0.018s", "0.723s", "-"],
        ["Task 5", "repeated query (5x, same conn)", "0.0024s", "0.277s uncached / 0.230s cached", "-"],
    ]
    add_table(ax_sum, ["Task", "Condition", "DuckDB", "Spark", "MapReduce"], sum_rows,
              col_widths=[0.10, 0.38, 0.15, 0.27, 0.14], fontsize=6.8)

    pdf.savefig(fig)
    plt.close(fig)


def page2(pdf):
    fig = plt.figure(figsize=PAGE_SIZE)
    gs = fig.add_gridspec(nrows=100, ncols=1, hspace=0,
                           left=0.045, right=0.97, top=0.98, bottom=0.02)

    y = 0

    def label(text, span=4, size=10):
        nonlocal y
        ax = fig.add_subplot(gs[y:y + span, 0])
        ax.axis("off")
        ax.text(0, 0.3, text, fontsize=size, weight="bold")
        y += span

    def body(text, span, size=7.3, width=128):
        nonlocal y
        ax = fig.add_subplot(gs[y:y + span, 0])
        ax.axis("off")
        ax.text(0, 1.0, wrapped(text, width), fontsize=size, va="top", linespacing=1.35)
        y += span

    label("4. Three observations that surprised us")
    body(
        "1) mrjob's overhead is NOT mostly fixed startup cost - a 10-row file finished in ~0.3s "
        "vs ~7.7s at 1M rows, so most of the cost scales with row count (per-record Python parsing "
        "and JSON-encoded intermediate pairs), not a one-time process boot.\n"
        "2) DuckDB's speedup from column pruning (3.3x, Query B vs A in Task 2) was proportionally "
        "LARGER than Spark's (2.3x) despite DuckDB already being ~10x faster overall - the already-fast "
        "engine still had proportionally more to gain from reading fewer bytes, not less.\n"
        "3) Spark chose a broadcast join for the zone lookup entirely on its own (no hint given) - and "
        "it matches exactly the map-side join a hand-designed MapReduce job would use for the same tiny "
        "lookup table, showing the same 'move the small side, not the large side' logic emerging "
        "independently in a cost-based optimizer and in manual algorithm design.",
        span=15,
    )

    label("5. A prediction that was wrong (or only partly correct)")
    body(
        "Part A predicted Spark's disadvantage vs DuckDB would SHRINK from 100K to 2M rows, since a "
        "large fixed SparkSession startup cost should amortize better at scale. The opposite happened: "
        "the Spark/DuckDB ratio grew from ~2.1x at 100K rows to ~3.2x at 2M (Task 4). The reused, "
        "already-warm SparkSession across the whole sweep removes JVM/session startup as a variable, so "
        "what's left scaling with rows is Spark's real per-task scheduling and serialization overhead - "
        "a cost DuckDB's single-process vectorized engine simply doesn't pay. Lesson: 'fixed overhead "
        "amortizes with scale' is true only for the startup component; a per-row distributed-execution "
        "tax is a separate, real cost that shows up once startup stops being the variable.",
        span=11,
    )

    label("6. Projection/filter (Task 2) and data movement/join strategy (Task 3)")
    body(
        "Task 2: same 6,735 rows, same filter, in both queries - the cost difference comes entirely from "
        "I/O volume. Both engines push the filter to the Parquet scan (Spark's PushedFilters, DuckDB's "
        "Filters: inside READ_PARQUET), so row selection costs the same; but Query B's scan reads only "
        "4-5 of 20 columns (confirmed in both explain outputs), so it physically reads far fewer bytes. "
        "Task 3: Spark's plan shows BroadcastHashJoin/BroadcastExchange for the 265-row lookup, chosen by "
        "the optimizer, not forced - the only remaining Exchange is for the post-join aggregation, not the "
        "join. DuckDB's plan uses a plain HASH_JOIN with no broadcast/exchange operator at all, since a "
        "single embedded process has nothing to distribute - the single-machine analogue of the same idea.",
        span=13,
    )

    label("7. Task 6 - choose the tool")
    ax_t6 = fig.add_subplot(gs[y:y + 30, 0])
    y += 30
    t6_rows = [
        ["A", "5GB Parquet, 16GB RAM,\n8 SQL queries", "DuckDB", "Fits RAM easily; columnar+repeated SQL\nis DuckDB's strength (Task 2)."],
        ["B", "20TB logs, already\ndistributed, nightly batch", "MapReduce", "Data locality exists; fault-tolerant batch is\nMapReduce's target (real cluster, not local mrjob)."],
        ["C", "Multi-stage joins+transforms\n+ML on cluster", "Spark", "Iterative work keeps data in memory across\nstages (.cache/.persist); MLlib covers training."],
        ["D", "30GB CSV, 32GB RAM,\n5 aggregates, no cluster", "DuckDB", "No cluster to justify Spark's overhead;\nDuckDB streams/spills for larger-than-comfy data."],
        ["E", "2GB data, colleague wants\na Spark cluster", "DuckDB\n(reject cluster)", "Anti-pattern this assignment warns against;\n2GB is trivial single-machine data."],
        ["F", "200GB, no info on\nformat/queries/RAM/dist.", "Insufficient\ninfo", "Every factor shown to matter in Tasks 1-5\n(format, memory, distribution) is unknown."],
    ]
    tbl = add_table(ax_t6, ["#", "Situation", "Choice", "Reasoning (compressed)"], t6_rows,
                     col_widths=[0.025, 0.24, 0.14, 0.55], fontsize=6.6)
    for row in range(1, len(t6_rows) + 1):
        for col in range(4):
            tbl[(row, col)].set_height(tbl[(row, col)].get_height() * 1.7)

    label("8. Conclusion (what factor other than dataset size mattered most)", size=9.5)
    body(
        "Execution model overhead, not row count, was the dominant factor. At every scale tested, "
        "whether a system was an embedded single process (DuckDB) or paid JVM/distributed-scheduling "
        "costs (Spark) or per-record Python/subprocess costs (local mrjob) mattered more than how many "
        "rows it processed - DuckDB stayed nearly flat from 100K to 2M rows while mrjob scaled almost "
        "linearly. File format ran a close second: Parquet's column pruning and predicate pushdown cut "
        "I/O regardless of engine (Task 2), something row-oriented CSV cannot offer. Data locality "
        "mattered for the join (Task 3: broadcast beats shuffling the large side) and for choosing "
        "MapReduce only when data is already distributed (Task 6-B). Dataset size only became decisive "
        "when it interacted with available RAM (Task 6-D/F), not on its own.",
        span=10, size=7.5,
    )

    pdf.savefig(fig)
    plt.close(fig)


def main():
    with PdfPages(OUT_PDF) as pdf:
        page1(pdf)
        page2(pdf)
    print(f"Wrote {OUT_PDF}")


if __name__ == "__main__":
    main()
