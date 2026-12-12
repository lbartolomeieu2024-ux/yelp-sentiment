"""Compare saved fixed-size benchmark runs; never rerun the pipelines.

Run from the repository root:
  python scripts/analysis/strong_scaling_comparison.py
  python scripts/analysis/strong_scaling_comparison.py --dir results/final/sample
  python scripts/analysis/strong_scaling_comparison.py --runs 'results/final/timings/job123/*.csv' 'results/final/timings/job124/*.csv'
By default, select the latest job folder per configuration. An incomplete latest
submission is flagged rather than supplemented with older repetitions. Use --runs
to explicitly choose historical jobs using matching reviews. Profiles and weak-scaling folders are not scanned.
"""
import argparse
import glob
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.comparison import comparison_table, latest_submissions, load_runs


def plot_comparison(table, output, metric="elapsed_s"):
    """Plot elapsed time and sequential speedup separately for each input/context."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    contexts = list(table.groupby(["n_reviews", "cache", "node"], dropna=False))
    paths = []
    for number, ((reviews, cache, node), context) in enumerate(contexts, 1):
        path = output if len(contexts) == 1 else output.with_name(f"{output.stem}_{number}{output.suffix}")
        path.parent.mkdir(parents=True, exist_ok=True)
        fig, (time_ax, speed_ax) = plt.subplots(1, 2, figsize=(12, 4.8), layout="constrained")
        for (version, config), group in context.groupby(["version", "config"]):
            group = group.sort_values("workers")
            details = ";".join(part for part in config.split(";") if not part.startswith(("timing=", "warmup=")))
            label = version + (f" ({details})" if details else "")
            # CPU allocations remain visible; do not connect conflicting points.
            if group["workers"].duplicated().any():
                time_ax.scatter(group["workers"], group["median_s"], label=label + " [multiple CPU allocations]")
                continue
            measured = group[group["complete"]]
            if version == "sequential":
                for row in measured.itertuples():
                    time_ax.axhline(row.median_s, linestyle="--", label="sequential baseline")
            elif not measured.empty:
                time_ax.errorbar(measured["workers"], measured["median_s"],
                                 yerr=[measured["median_s"] - measured["min_s"], measured["max_s"] - measured["median_s"]],
                                 marker="o", capsize=3, label=label)
                comparable = measured[measured["status"] == "ok"]
                if not comparable.empty:
                    speed_ax.plot(comparable["workers"], comparable["speedup"], marker="o", label=label)
            incomplete = group[~group["complete"]]
            if not incomplete.empty:
                time_ax.scatter(incomplete["workers"], incomplete["median_s"], marker="x", label=f"{version} (incomplete)")
        speed_ax.axhline(1, color="gray", linestyle="--", label="sequential baseline")
        for ax, ylabel in ((time_ax, "Median time (s); bars show minimum–maximum"),
                           (speed_ax, "Speedup versus sequential median")):
            ax.set_xlabel("Workers / Polars threads")
            ax.set_ylabel(ylabel)
            ax.set_xticks(sorted(context["workers"].unique()))
            ax.grid(alpha=0.25)
        # One legend under both panels: the configuration labels are too long to fit inside an axis.
        entries = {}
        for ax in (time_ax, speed_ax):
            for handle, label in zip(*ax.get_legend_handles_labels()):
                entries.setdefault(label, handle)
        if entries:
            fig.legend(list(entries.values()), list(entries), loc="outside lower center", ncol=1, fontsize=7)
        fig.suptitle(f"Strong scaling: {int(reviews):,} reviews | {metric} | cache={cache} | node={node}")
        fig.savefig(path, dpi=160)
        plt.close(fig)
        paths.append(path)
    return paths


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dir", default="results/final")
    parser.add_argument("--runs", nargs="+", help="explicit timing file paths or glob patterns")
    parser.add_argument("--metric", choices=["elapsed_s", "compute_s"], default="elapsed_s")
    parser.add_argument("--min-runs", type=int, default=5)
    parser.add_argument("--table", help="output CSV path")
    parser.add_argument("--out", help="output plot path (multiple input sizes get separate plots)")
    args = parser.parse_args()
    if args.min_runs < 1:
        parser.error("--min-runs must be positive")
    patterns = args.runs or [str(Path(args.dir) / "timings" / "job*" / "*.csv")]
    paths = sorted({path for pattern in patterns for path in glob.glob(str(Path(pattern).expanduser()))})
    if not paths:
        parser.error("no timing files found; run the jobs first or supply --runs")
    try:
        runs = load_runs(paths)
        if not args.runs:
            runs = latest_submissions(runs)
        table = comparison_table(runs, args.metric, args.min_runs)
    except ValueError as error:
        parser.error(str(error))
    tag = "" if args.metric == "elapsed_s" else "_compute"
    output = Path(args.table or Path(args.dir) / "summaries" / f"strong_scaling_table{tag}.csv")
    output.parent.mkdir(parents=True, exist_ok=True)
    table.round(4).to_csv(output, index=False)
    plot_path = Path(args.out or Path(args.dir) / "summaries" / f"strong_scaling_plot{tag}.png")
    for path in plot_comparison(table, plot_path, args.metric):
        print(f"plot: {path}")
    print(table[["version", "workers", "n_reviews", "runs", "median_s", "min_s", "max_s",
                 "speedup", "status"]].round(3).to_string(index=False))
    print(f"table: {output}")


if __name__ == "__main__":
    main()
