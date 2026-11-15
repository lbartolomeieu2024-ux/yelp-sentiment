"""Analyze Yelp sentiment with Polars and time each stage of the pipeline.

This script currently reads prepared Parquet files, optionally limits the number
of reviews, and scores their text using the same VADER function as the sequential
baseline. It groups reviews by business and month, saves the summary table, and
appends one measurement row per normal run. An optional --profile flag reports
Python function calls and their costs without appending benchmark measurements.

What Polars does here
--------------------
Polars is a library for working with tables, called DataFrames, whose rows are
records and whose columns are fields such as text or stars. Its processing engine
is written in Rust and can divide supported table operations among CPU threads
within one process. This makes it a different approach from manually assigning
batches to separate Python processes. Polars also offers lazy execution: we first
describe which files, columns, and rows we want, then ask it to execute that plan.
This allows it to avoid loading unnecessary columns and limit the rows read.
Here, it reads Parquet, a format that stores data by column, adds sentiment
columns, and uses its built-in grouping operations to summarize reviews.
However, VADER still runs as a Python function once per review: putting that call
inside Polars does not automatically make the scoring parallel. The experiment
will measure whether faster reading and grouping improve the whole pipeline.
"""

import argparse
import cProfile
import os
import platform
import pstats
import sys
import time
from datetime import datetime
from pathlib import Path

# Set the thread limit before importing Polars, when its thread pool is created.
# --workers means Polars threads within one process, not VADER worker processes.
if __name__ == "__main__":
    thread_parser = argparse.ArgumentParser(add_help=False)
    thread_parser.add_argument("--workers", type=int, default=1)
    thread_args, _ = thread_parser.parse_known_args()
    if thread_args.workers < 1:
        thread_parser.error("--workers must be at least 1")
    os.environ["POLARS_MAX_THREADS"] = str(thread_args.workers)

_import_start = time.perf_counter()
import polars as pl

# When this file runs directly, Python searches scripts/ for imported modules.
# Add its parent folder (the repository root) so it can also find src/sentiment.py.
REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from src.sentiment import score, label
from src.aggregate import star_class
from src.io_utils import append_result_row

STARTUP_S = time.perf_counter() - _import_start

def read_reviews(input_path, n_reviews=None):
    """Load the required review columns from one Parquet file or several parts."""
    # Convert the input to a path and expand ~ to the user's home directory.
    path = Path(input_path).expanduser()

    # Accept either a single file or a folder of part-*.parquet files.
    # The * matches every partition, treating the separate files as one table.
    source = str(path / "part-*.parquet") if path.is_dir() else str(path)

    # Build the reading plan without loading the review rows yet. Keep only the
    # business, month, stars, and text needed for scoring and later summaries.
    query = pl.scan_parquet(source).select(
        "business_id",
        "month",
        "stars",
        "text",
    )

    # If a limit is supplied, include it in the plan so small development runs
    # can stop reading early. None means that all reviews are requested.
    if n_reviews is not None:
        query = query.head(n_reviews)

    # Execute the plan. The resulting DataFrame holds the selected reviews in
    # memory; lazy planning alone does not make this a memory-bounded pipeline.
    return query.collect()

def score_reviews(reviews, method="map_elements"):
    """Return the review table with an additional score between -1 and +1."""
    if method == "batch":
        # Compare element mapping with a Python loop over the loaded review
        # batch. Both methods call the same VADER function once per review.
        scores = [score(text) for text in reviews.get_column("text")]
        return reviews.with_columns(pl.Series("compound", scores, dtype=pl.Float64))

    return reviews.with_columns(
        # Select each text and pass it to the shared VADER score() function.
        # Float64 declares a decimal result; alias names the new column compound.
        # with_columns keeps the existing columns and adds the calculated scores.
        pl.col("text")
        .map_elements(score, return_dtype=pl.Float64)
        .alias("compound")
    )

def classify_reviews(reviews):
    """Use the baseline's classification functions and check their agreement."""
    classified = reviews.with_columns(
        # Apply the shared rules to each score and star rating, rather than
        # repeating their thresholds here. Both functions return text labels.
        pl.col("compound")
        .map_elements(label, return_dtype=pl.String)
        .alias("sentiment"),
        pl.col("stars")
        .map_elements(star_class, return_dtype=pl.String)
        .alias("star_sentiment"),
    )

    # Use a separate step because these two columns must exist before comparing
    # them. True means VADER and the customer's rating give the same class.
    return classified.with_columns(
        (pl.col("sentiment") == pl.col("star_sentiment")).alias("agree")
    )

def aggregate_reviews(reviews):
    """Produce the same business/month summary columns as the baseline."""
    # Keep counts and sums first, then divide by each group's review count.
    # Adding True/False values counts how many reviews satisfy a condition.
    # Int64 gives enough room for counts on large datasets.
    counts = reviews.lazy().group_by("business_id", "month").agg(
        pl.len().cast(pl.Int64).alias("n_reviews"),
        (pl.col("sentiment") == "positive").cast(pl.Int64).sum().alias("n_pos"),
        (pl.col("sentiment") == "neutral").cast(pl.Int64).sum().alias("n_neu"),
        (pl.col("sentiment") == "negative").cast(pl.Int64).sum().alias("n_neg"),
        pl.col("compound").sum().alias("sum_compound"),
        pl.col("agree").cast(pl.Int64).sum().alias("n_agree"),
    )

    # Match the baseline's column names and order. Sorting makes the output
    # independent of the order in which Polars finishes processing groups.
    return counts.select(
        "business_id", "month", "n_reviews",
        (pl.col("n_pos") / pl.col("n_reviews")).alias("share_pos"),
        (pl.col("n_neu") / pl.col("n_reviews")).alias("share_neu"),
        (pl.col("n_neg") / pl.col("n_reviews")).alias("share_neg"),
        (pl.col("sum_compound") / pl.col("n_reviews")).alias("mean_compound"),
        (pl.col("n_agree") / pl.col("n_reviews")).alias("agreement"),
    ).sort("business_id", "month").collect()


def main():
    # Define the command-line options: where the data lives and how many reviews
    # to read. argparse checks the arguments and provides the --help message.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        required=True,
        help="Parquet file or folder containing part-*.parquet files",
    )
    parser.add_argument(
        "--n-reviews",
        type=int,
        default=None,
        help="Read only the first N reviews; default: all",
    )
    parser.add_argument(
        "--workers", type=int, default=1,
        help="Number of Polars threads; VADER scoring remains sequential",
    )
    parser.add_argument(
        "--scoring", choices=["map_elements", "batch"], default="map_elements",
        help="Apply VADER through Polars or a Python loop over the loaded batch",
    )
    parser.add_argument(
        "--output", default="~/data/yelp/polars_table.csv",
        help="Where to save the business/month summary (keep outside Git)",
    )
    parser.add_argument(
        "--results", default="results/polars.csv",
        help="Measurement CSV: append one row per normal run",
    )
    parser.add_argument(
        "--repetition", type=int, default=1,
        help="Repetition number recorded in the measurement CSV",
    )
    parser.add_argument(
        "--profile",
        action="store_true",
        help="Show Python function-call statistics; adds overhead to timings",
    )
    args = parser.parse_args()

    # Reject zero or negative limits rather than silently processing no reviews.
    if args.n_reviews is not None and args.n_reviews < 1:
        parser.error("--n-reviews must be at least 1")
    if args.repetition < 1:
        parser.error("--repetition must be at least 1")

    output = Path(args.output).expanduser()
    results = Path(args.results).expanduser()
    if output.resolve() == results.resolve():
        parser.error("--output and --results must be different files")
    output.parent.mkdir(parents=True, exist_ok=True)
    if not args.profile:
        results.parent.mkdir(parents=True, exist_ok=True)
    load = os.getloadavg()[0]

    # Profiling is optional because tracking function calls slows the program.
    # Cover reading through writing, excluding imports, argument parsing,
    # measurement logging, and preview printing. Individual operations inside
    # Polars' Rust code are not visible to this Python profiler.
    profiler = cProfile.Profile() if args.profile else None
    if profiler is not None:
        profiler.enable()

    # perf_counter measures elapsed (wall-clock) time, including any waiting.
    # read_reviews includes both building the query and actually loading data.
    t0 = time.perf_counter()
    reviews = read_reviews(args.input, args.n_reviews)
    t1 = time.perf_counter()

    # This interval includes VADER calls and adding their results to the table.
    scored = score_reviews(reviews, args.scoring)
    t2 = time.perf_counter()
    classified = classify_reviews(scored)
    t3 = time.perf_counter()

    table = aggregate_reviews(classified)
    t4 = time.perf_counter()
    table.write_csv(output)
    t5 = time.perf_counter()

    if profiler is not None:
        profiler.disable()

    read_s = t1 - t0
    score_s = t2 - t1
    classify_s = t3 - t2
    group_s = t4 - t3
    write_s = t5 - t4
    total_s = t5 - t0
    # Keep the two scoring experiments separate when analyzing results.
    version = f"polars_{args.scoring}"
    print(
        f"Version: {version} | Polars threads: {pl.thread_pool_size()} | "
        f"Repetition: {args.repetition} | Import startup: {STARTUP_S:.3f}s"
    )
    print(
        f"Read: {read_s:.3f}s | Score: {score_s:.3f}s | "
        f"Classify: {classify_s:.3f}s | Group: {group_s:.3f}s | "
        f"Write: {write_s:.3f}s | Total: {total_s:.3f}s"
    )
    if profiler is not None:
        print("Profiling enabled: these timings include profiler overhead.")

    # Preview the business/month summaries, without displaying review texts.
    print(f"Processed {reviews.height:,} reviews into {table.height:,} business/month rows")
    print(f"Summary saved to: {output}")
    print(table.head(5))

    if not args.profile:
        # Reuse the team's locked CSV writer and measurement column format.
        # aggregate_s includes classification and grouping. Total includes CSV
        # output, but excludes import startup and measurement logging, as in
        # the sequential baseline. Each stage is elapsed time, not CPU time.
        append_result_row(str(results), {
            "version": version, "workers": pl.thread_pool_size(),
            "n_reviews": reviews.height, "repetition": args.repetition,
            "elapsed_s": total_s, "read_s": read_s, "score_s": score_s,
            "aggregate_s": classify_s + group_s, "node": platform.node(),
            "slurm_job_id": os.environ.get("SLURM_JOB_ID", ""),
            "node_load": round(load, 2), "date": datetime.now().isoformat(),
        })
        print(f"Measurement appended to: {results}")
    else:
        print("Profiled measurements were not appended to the results CSV.")

    if profiler is not None:
        # ncalls: how often a function runs.
        # tottime: time inside it, excluding functions it calls.
        # cumtime: time inside it AND the functions it calls; do not add these
        # across rows, because parent and child functions include the same time.
        stats = pstats.Stats(profiler).strip_dirs()
        for sort_by, title in (
            ("calls", "Most function calls"),
            ("tottime", "Most time inside the function itself"),
            ("cumulative", "Most time including called functions"),
        ):
            print(f"\n{title} (top 15)")
            stats.sort_stats(sort_by).print_stats(15)


# Run the command-line workflow only when this file is executed directly.
# Importing its functions from a test should not start reading or scoring data.
if __name__ == "__main__":
    main()
