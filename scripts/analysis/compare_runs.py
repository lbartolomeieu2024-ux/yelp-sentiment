"""Compare saved fixed-size benchmark runs; never rerun the pipelines.

Run from the repository root:
  python scripts/analysis/compare_runs.py
  python scripts/analysis/compare_runs.py --dir results/final/sample
  python scripts/analysis/compare_runs.py --runs 'results/final/timings/job123/*.csv' 'results/final/timings/job124/*.csv'
Select only jobs using matching reviews. Duplicate repetitions require selecting
one experiment explicitly. Profiles and weak-scaling folders are not scanned.
"""
import argparse
import glob
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.comparison import comparison_table, load_runs


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dir", default="results/final")
    parser.add_argument("--runs", nargs="+", help="explicit timing file paths or glob patterns")
    parser.add_argument("--metric", choices=["elapsed_s", "compute_s"], default="elapsed_s")
    parser.add_argument("--min-runs", type=int, default=5)
    parser.add_argument("--table", help="output CSV path")
    args = parser.parse_args()
    if args.min_runs < 1:
        parser.error("--min-runs must be positive")
    patterns = args.runs or [str(Path(args.dir) / "timings" / "job*" / "*.csv")]
    paths = sorted({path for pattern in patterns for path in glob.glob(str(Path(pattern).expanduser()))})
    if not paths:
        parser.error("no timing files found; run the jobs first or supply --runs")
    try:
        table = comparison_table(load_runs(paths), args.metric, args.min_runs)
    except ValueError as error:
        parser.error(str(error))
    tag = "" if args.metric == "elapsed_s" else "_compute"
    output = Path(args.table or Path(args.dir) / "summaries" / f"comparison{tag}.csv")
    output.parent.mkdir(parents=True, exist_ok=True)
    table.round(4).to_csv(output, index=False)
    print(table[["version", "workers", "n_reviews", "runs", "median_s", "min_s", "max_s",
                 "speedup", "status"]].round(3).to_string(index=False))
    print(f"table: {output}")


if __name__ == "__main__":
    main()
