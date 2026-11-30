"""Build the weak-scaling efficiency table and plot from the results CSVs.

Weak scaling (Lecture 16) gives n times the work to n workers. This script
reads the runs of the weak-scaling experiment (jobs/submit_weak.sh): one
runs.csv per problem size, in <dir>/n<reviews>/. A run belongs to the experiment
when its problem has workers x N reviews, where N is the reviews per worker.
The sequential version always has 1 worker and is kept for every problem size.

What the table contains
-----------------------
The time T(p, p x N) is the median of the repetitions, reported with the
minimum and the maximum. The efficiency is E(p) = T(1, N) / T(p, p x N); 1.0
means the time stays the same when workers and work grow together. The baseline
T(1, N) is the same version with ONE worker (Lecture 16). A version without
1-worker runs is compared with the sequential version on N reviews, and the
table says which baseline was used.

The script writes <dir>/weak_scaling_table.csv and <dir>/weak_scaling_plot.png,
and prints the table. With --metric compute_s the two files end in _compute, so
both views can be kept.

Usage (from the repository root)
--------------------------------
The final results in results/final/weak, with N = 200,000:
  python scripts/analysis/weak_scaling.py
The test runs:
  python scripts/analysis/weak_scaling.py --dir results_test/weak --n-per-worker 200
Only the compute stage:
  python scripts/analysis/weak_scaling.py --metric compute_s
"""

import argparse
import glob
import os

import pandas as pd

# These are the time columns of the results CSV, and the columns of the output
# table in the order in which they are written.
TIMES = ["elapsed_s", "compute_s", "merge_s", "table_s", "write_s", "startup_s", "idle_s", "read_s", "score_s", "aggregate_s"]
COLUMNS = ["version", "config", "workers", "n_reviews", "runs", "median_s", "min_s", "max_s",
           "baseline", "t1_s", "efficiency", "efficiency_lo", "efficiency_hi", "efficiency_vs_sequential",
           "scaled_speedup", "linearity", "compute_s", "merge_s", "table_s", "write_s", "startup_s",
           "idle_share", "score_us_per_review", "load_max", "nodes"]

# Each version has one fixed colour and marker, the same in every plot (checked
# for colour-blind readers); the text stays dark. Any other version name takes
# the next entry of the OTHER lists, in this order.
COLORS = {"processes": "#257de0", "dask": "#f47230", "polars": "#00b894"}
OTHER_COLORS = ["#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
MARKERS = {"processes": "o", "dask": "s", "polars": "^"}
OTHER_MARKERS = ["D", "v", "P", "X", "*"]
INK, INK_2, GRID, AXIS, GRAY = "#191919", "#666666", "#e7e7e7", "#c2c2c2", "#9c9c9c"


def load_runs(paths):
    """Read the runs.csv files and put all the runs in one table."""
    # The columns are the ones of src/io_utils.py. Read version, config, and
    # node as text, also when a column looks like a number.
    text = {"version": str, "config": str, "node": str}
    frames = [pd.read_csv(path, dtype=text).assign(source=path) for path in paths]
    runs = pd.concat(frames, ignore_index=True)

    # A time that a version did not measure is empty in the CSV and becomes NaN
    # here. A missing text value becomes an empty string.
    for name in ["workers", "n_reviews", "repetition", "node_load"] + TIMES:
        runs[name] = pd.to_numeric(runs[name], errors="coerce") if name in runs else float("nan")
    for name in ["config", "node"]:
        runs[name] = runs[name].fillna("") if name in runs else ""
    return runs


def weak_table(runs, n_per_worker, metric="elapsed_s", sequential="sequential", baseline="same"):
    """Return one row per version, configuration, and number of workers."""
    # metric is the time that is compared: elapsed_s (compute + table + write,
    # the default) or compute_s. p says how many times bigger a problem is than
    # the problem of one worker.
    runs = runs[runs["version"] != "to_parquet"].copy()
    runs["p"] = runs["n_reviews"] / n_per_worker
    is_seq = runs["version"] == sequential
    on_grid = (runs["p"] >= 1) & (runs["p"] == runs["p"].round())

    # A weak-scaling run has p workers on p x N reviews; the sequential version
    # has 1 worker on p x N reviews. Other runs are left out and counted.
    keep = on_grid & ((is_seq & (runs["workers"] == 1)) | (~is_seq & (runs["workers"] == runs["p"])))
    skipped = int((~keep).sum())
    runs = runs[keep].copy()
    runs["p"] = runs["p"].round().astype(int)

    # Summarize the repetitions with their median and spread, not a single run.
    table = runs.groupby(["version", "config", "p"], sort=True).agg(
        n_reviews=("n_reviews", "first"), runs=(metric, "count"),
        median_s=(metric, "median"), min_s=(metric, "min"), max_s=(metric, "max"),
        compute_s=("compute_s", "median"), merge_s=("merge_s", "median"),
        table_s=("table_s", "median"), write_s=("write_s", "median"), startup_s=("startup_s", "median"),
        idle_s=("idle_s", "median"), read_s=("read_s", "median"), score_s=("score_s", "median"),
        aggregate_s=("aggregate_s", "median"), load_max=("node_load", "max"),
        nodes=("node", lambda s: "+".join(sorted(set(s) - {""}))),
    ).reset_index()
    table["n_reviews"] = table["n_reviews"].astype(int)
    seq_rows = table["version"] == sequential
    table["workers"] = table["p"].where(~seq_rows, 1)

    # Find the baselines: T(1, N) of every version (its own runs with 1 worker)
    # and the sequential time of every size. t_seq maps p to the sequential
    # time on p x N reviews.
    t_seq = table[seq_rows].groupby("p")["median_s"].median().to_dict()
    own = {(r.version, r.config): r.median_s for r in table[~seq_rows].itertuples() if r.p == 1}
    nan = float("nan")
    rows = []
    for r in table.itertuples():
        row = {"baseline": "", "t1_s": nan, "efficiency": nan, "efficiency_lo": nan, "efficiency_hi": nan,
               "efficiency_vs_sequential": nan, "scaled_speedup": nan, "linearity": nan}
        if r.version == sequential:
            # This is a design check: with the same cost per review at every
            # size, p times the reviews take p times the time.
            if 1 in t_seq:
                row["linearity"] = r.median_s / (r.p * t_seq[1])
        else:
            if baseline == "same" and (r.version, r.config) in own:
                row["baseline"], row["t1_s"] = "same version, 1 worker", own[(r.version, r.config)]
            elif 1 in t_seq:
                row["baseline"], row["t1_s"] = "sequential", t_seq[1]

            # E(p) = T(1, N) / T(p, p x N). The low and high values use the
            # slowest and the fastest run.
            row["efficiency"] = row["t1_s"] / r.median_s
            row["efficiency_lo"] = row["t1_s"] / r.max_s
            row["efficiency_hi"] = row["t1_s"] / r.min_s
            if 1 in t_seq:
                row["efficiency_vs_sequential"] = t_seq[1] / r.median_s

            # The scaled speedup says how many times faster the version is than
            # 1 worker on the SAME problem.
            if r.p in t_seq:
                row["scaled_speedup"] = t_seq[r.p] / r.median_s
        rows.append(row)
    table = pd.concat([table, pd.DataFrame(rows, index=table.index)], axis=1)

    # Add two measurements that explain an efficiency below 1 (Lecture 16, "Why
    # weak scaling is not flat"). The first is the score time per review, added
    # over the workers: if it grows with p, the workers slow each other down.
    measured = table["score_s"] > 0
    table["score_us_per_review"] = (1e6 * table["score_s"] / table["n_reviews"]).where(measured)

    # The second is the share of the worker time that was idle. It is reported
    # only where the version measured the work of its workers.
    busy = table[["read_s", "score_s", "aggregate_s"]].fillna(0).sum(axis=1)
    available = table["workers"] * table["compute_s"]
    table["idle_share"] = (table["idle_s"] / available).where((busy > 0) & (available > 0))

    table = table.sort_values(["version", "config", "p"]).reset_index(drop=True)
    return table[COLUMNS], skipped


def labels(table):
    """Return the name of each line in the plot."""
    # The name is the version, plus its configuration when a version has more
    # than one.
    n_configs = table.groupby("version")["config"].nunique()
    return [v if n_configs[v] == 1 or c == "" else f"{v} ({c})" for v, c in zip(table["version"], table["config"])]


def problems(table, skipped, min_runs, sequential="sequential"):
    """List the things that must be explained in the report."""
    # The notes are printed; no run is removed because of them.
    notes = []
    if skipped:
        notes.append(f"{skipped} runs are not part of the experiment (reviews are not workers x N) and were left out")
    for r in table[table["runs"] < min_runs].itertuples():
        notes.append(f"{r.version} (workers = {r.workers}, reviews = {r.n_reviews:,}) has {r.runs} of the {min_runs} runs the project asks for")
    parallel = table[table["version"] != sequential]
    for version in sorted(set(parallel.loc[parallel["baseline"] == "sequential", "version"])):
        notes.append(f"{version} has no runs with 1 worker: its baseline is the sequential version")
    for version in sorted(set(parallel.loc[parallel["baseline"] == "", "version"])):
        notes.append(f"{version} has no baseline (no 1-worker runs and no sequential runs on N reviews): no efficiency")
    all_nodes = sorted({node for nodes in table["nodes"] for node in nodes.split("+") if node})
    if len(all_nodes) > 1:
        notes.append(f"the runs come from {len(all_nodes)} nodes ({', '.join(all_nodes)}): compare only runs of the same node")
    return notes


def plot_weak(table, out, n_per_worker, metric="elapsed_s", sequential="sequential", title=None):
    """Plot the time and the efficiency against the number of workers."""
    # The plot has two panels, each with its ideal as a dashed line. The Agg
    # backend draws to a file, so no screen is needed (the cluster has none).
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D
    from matplotlib.ticker import FuncFormatter, LogLocator

    # Keep the lines always in the same order. The colour follows the version,
    # not the position of the line.
    table = table.assign(label=labels(table))
    names = list(dict.fromkeys(table.loc[table["version"] != sequential, "label"]))
    lines = [n for n in COLORS if n in names] + [n for n in names if n not in COLORS]
    spare = iter(zip(OTHER_COLORS, OTHER_MARKERS))
    style = {}
    for name in lines:
        style[name] = (COLORS[name], MARKERS[name]) if name in COLORS else next(spare, None)

        # With more lines than colours that can be told apart, stop instead of
        # inventing more colours.
        if style[name] is None:
            raise SystemExit("too many lines for one plot: choose the versions with --versions")

    ps = sorted(set(table["workers"]) | set(table["n_reviews"] // n_per_worker))
    fig, (ax_t, ax_e) = plt.subplots(1, 2, figsize=(11.5, 4.9))
    mark = dict(lw=2, ms=8, mec="white", mew=1.5, capsize=3, elinewidth=1)

    # With only the size N, the sequential version is just the baseline, already
    # drawn as the dashed ideal. With more sizes, draw what ONE worker needs for
    # the same problems as a wide band, so a line on top of it stays visible.
    seq = table[table["version"] == sequential].assign(p=lambda d: d["n_reviews"] // n_per_worker)
    show_seq = len(seq) > 1
    if show_seq:
        ax_t.plot(seq["p"], seq["median_s"], "-", color=AXIS, lw=7, solid_capstyle="round", zorder=1)
    ends = []
    for name in lines:
        d = table[table["label"] == name]
        color, marker = style[name]
        ax_t.errorbar(d["workers"], d["median_s"], yerr=[d["median_s"] - d["min_s"], d["max_s"] - d["median_s"]],
                      fmt="-", marker=marker, color=color, zorder=3, **mark)

        # The ideal of this version is the time of its baseline, at every
        # number of workers. t1 == t1 is false only when t1 is NaN (no baseline).
        t1 = d["t1_s"].iloc[0]
        if t1 == t1:
            ax_t.plot([min(ps), max(ps)], [t1, t1], "--", color=color, lw=1, alpha=0.7, zorder=2)
        e = d[d["efficiency"].notna()]
        if len(e):
            ax_e.errorbar(e["workers"], e["efficiency"],
                          yerr=[e["efficiency"] - e["efficiency_lo"], e["efficiency_hi"] - e["efficiency"]],
                          fmt="-", marker=marker, color=color, zorder=3, **mark)
            ends.append((e["efficiency"].iloc[-1], e["workers"].iloc[-1]))
    ax_e.axhline(1.0, ls="--", color=GRAY, lw=1, zorder=1)

    what = {"elapsed_s": "compute + table + write", "compute_s": "compute stage"}.get(metric, metric)
    ax_t.set_title(f"Time T(p, p × N): {what}", fontsize=11, color=INK, loc="left")
    ax_t.set_ylabel("Time (s): median of the runs, bars from minimum to maximum", color=INK_2, fontsize=9)
    if table["max_s"].max() > 10 * table["min_s"].min():
        # A version that does not scale is many times slower: on a linear axis
        # it would flatten all the others. The limits leave room around the
        # points.
        ax_t.set_yscale("log")
        ax_t.yaxis.set_major_locator(LogLocator(base=10, subs=(1.0, 2.0, 5.0)))
        ax_t.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}" if v >= 1 else f"{v:g}"))
        ax_t.set_ylim(table["min_s"].min() / 1.3, table["max_s"].max() * 1.3)
    else:
        ax_t.set_ylim(0, table["max_s"].max() * 1.08)
    ax_e.set_title("Weak-scaling efficiency E(p) = T(1, N) / T(p, p × N)", fontsize=11, color=INK, loc="left")
    ax_e.set_ylabel("Efficiency (1.0 = the time does not grow)", color=INK_2, fontsize=9)
    top = table["efficiency_hi"].max()
    y_max = max(1.1, (top if top == top else 1.0) + 0.08)
    ax_e.set_ylim(0, y_max)

    # Write one number per line, at its last point (the rest is in the table).
    # Numbers that would overlap move up: a label is never placed on the axis
    # or on the number below it.
    gap, y_text = 0.055 * y_max, None
    for value, workers in sorted(ends):
        lowest = 0.03 * y_max if y_text is None else y_text + gap
        moved = value < lowest
        y_text = lowest if moved else value
        ax_e.annotate(f"{value:.2f}", (workers, value), xytext=(workers * 1.13, y_text), va="center", fontsize=9, color=INK,
                      arrowprops=dict(arrowstyle="-", color=GRAY, lw=0.8, shrinkA=1, shrinkB=5) if y_text - value > gap / 2 else None)

    for ax in (ax_t, ax_e):
        ax.set_xscale("log", base=2)
        ax.set_xticks(ps)
        ax.set_xticklabels([f"{p}\n{p * n_per_worker / 1e6:g}M" if n_per_worker >= 1000 else f"{p}\n{p * n_per_worker:,}" for p in ps])
        ax.xaxis.set_minor_locator(matplotlib.ticker.NullLocator())
        ax.yaxis.set_minor_locator(matplotlib.ticker.NullLocator())
        ax.set_xlim(min(ps) / 1.25, max(ps) * 1.5)
        ax.set_xlabel("Workers p (below: reviews in the problem = p × N)", color=INK_2, fontsize=9)

        # Draw the grid as solid hairlines: the dashes are kept for the ideal.
        ax.grid(True, which="major", color=GRID, lw=1)
        ax.set_axisbelow(True)
        ax.tick_params(colors=INK_2, labelsize=9, length=0)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        for side in ("left", "bottom"):
            ax.spines[side].set_color(AXIS)

    handles = [Line2D([], [], color=style[n][0], marker=style[n][1], lw=2, ms=8, mec="white", mew=1.5, label=n) for n in lines]
    if show_seq:
        handles.append(Line2D([], [], color=AXIS, lw=7, solid_capstyle="round", label=f"{sequential}: 1 worker on the same problem"))
    handles.append(Line2D([], [], color=GRAY, ls="--", lw=1, label="ideal: the time with 1 worker on N reviews"))
    fig.legend(handles=handles, loc="lower center", ncol=len(handles), frameon=False, fontsize=9, labelcolor=INK_2)
    fig.suptitle(title or f"Weak scaling: N = {n_per_worker:,} reviews per worker", fontsize=12, color=INK, x=0.01, ha="left")
    fig.tight_layout(rect=(0, 0.07, 1, 0.96))
    fig.savefig(out, dpi=200, facecolor="white")
    plt.close(fig)


def main():
    # Define the command-line options. RawDescriptionHelpFormatter keeps the
    # layout of the module docstring in the --help message.
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", default="results/final/weak", help="folder of the experiment: reads <dir>/*/runs.csv")
    ap.add_argument("--runs", nargs="*", default=None, help="other runs.csv files to read instead (patterns allowed)")
    ap.add_argument("--n-per-worker", type=int, default=200_000, help="N, the reviews per worker")
    ap.add_argument("--metric", choices=["elapsed_s", "compute_s"], default="elapsed_s", help="the time that is compared")
    ap.add_argument("--baseline", choices=["same", "sequential"], default="same",
                    help="T(1, N): the same version with 1 worker (default) or always the sequential version")
    ap.add_argument("--sequential", default="sequential", help="name of the sequential version in the CSV")
    ap.add_argument("--versions", nargs="*", default=None, help="versions to keep (default: all; the sequential one is always kept)")
    ap.add_argument("--min-runs", type=int, default=5, help="repetitions the project asks for")
    ap.add_argument("--table", default=None, help="output table (default: <dir>/weak_scaling_table.csv)")
    ap.add_argument("--out", default=None, help="output plot (default: <dir>/weak_scaling_plot.png)")
    ap.add_argument("--title", default=None, help="title of the plot")
    args = ap.parse_args()

    # Find the runs.csv files, one per problem size, and stop if there are none.
    patterns = args.runs if args.runs else [os.path.join(args.dir, "*", "runs.csv")]
    paths = sorted({path for pattern in patterns for path in glob.glob(os.path.expanduser(pattern))})
    if not paths:
        raise SystemExit(f"no runs.csv found in {patterns}: run jobs/submit_weak.sh first")

    # The compute view gets its own two files, so both views can be kept.
    tag = "" if args.metric == "elapsed_s" else "_" + args.metric[:-2]
    table_path = args.table or os.path.join(args.dir, f"weak_scaling_table{tag}.csv")
    plot_path = args.out or os.path.join(args.dir, f"weak_scaling_plot{tag}.png")

    # Build the table from the chosen versions, then save the table and the
    # plot. The sequential version is always kept, because it is a baseline.
    runs = load_runs(paths)
    if args.versions:
        runs = runs[runs["version"].isin(args.versions + [args.sequential])]
    table, skipped = weak_table(runs, args.n_per_worker, args.metric, args.sequential, args.baseline)
    if table.empty:
        raise SystemExit(f"no run has workers x {args.n_per_worker:,} reviews: is --n-per-worker right?")
    table.round(4).to_csv(table_path, index=False)
    plot_weak(table, plot_path, args.n_per_worker, args.metric, args.sequential, args.title)

    # Print the main columns of the table, followed by the notes for the report.
    shown = ["version", "workers", "n_reviews", "runs", "median_s", "min_s", "max_s", "efficiency",
             "scaled_speedup", "linearity", "merge_s", "idle_share", "score_us_per_review", "load_max"]
    print(f"{len(paths)} files, metric {args.metric}, N = {args.n_per_worker:,} reviews per worker")
    print(table.assign(version=labels(table))[shown].round(3).to_string(index=False, na_rep="-"))
    for note in problems(table, skipped, args.min_runs, args.sequential):
        print("NOTE:", note)
    print(f"table: {table_path} | plot: {plot_path}")


# Run the analysis only when this file is executed directly. Importing its
# functions from a test should not read any results or draw a plot.
if __name__ == "__main__":
    main()
