"""Analyze Yelp sentiment with Polars and time each stage of the pipeline.

This script currently reads prepared Parquet files, optionally limits the number
of reviews, and scores their text using the same VADER function as the sequential
baseline. It groups reviews by business and month, saves the summary table, and
appends one measurement row per normal run using the shared template. An optional
--profile python or --profile syscalls reports calls per stage without
appending benchmark measurements.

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

import os
import sys
import time

_t0 = time.perf_counter()
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.run_common import (
    check_reference, validate_output, create_profiles, WARMUP_RECORDS,
    Timer, parse_args, report, set_threads, write_table,
)

VERSION = "polars"

# 1. ARGUMENTS: common options come from run_common.
def add_options(parser):
    pass


# 2. ENVIRONMENT: set threads before importing Polars, as in the template.
# Keep imports safe for tests: importing this module does not parse their CLI.
if __name__ == "__main__":
    args = parse_args(__doc__, add_arguments=add_options)
    set_threads(args.workers)

# 3. IMPORTS: counted in startup_s by the common report function.
from pathlib import Path

import polars as pl

from src.sentiment import score, label
from src.aggregate import star_class, to_table
from src.timing import ThreadProfiles

IMPORT_S = time.perf_counter() - _t0

# 4. ENGINE: retain the existing Polars reading, scoring and grouping.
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

def score_reviews(reviews, wrap=None):
    """Return the review table with an additional score between -1 and +1.

    wrap is used only by profiled runs: it records the calls in the thread that runs them.
    """
    function = wrap(score, count=True) if wrap else score
    return reviews.with_columns(
        # Select each text and pass it to the shared VADER score() function.
        # Float64 declares a decimal result; alias names the new column compound.
        # with_columns keeps the existing columns and adds the calculated scores.
        pl.col("text")
        .map_elements(function, return_dtype=pl.Float64)
        .alias("compound")
    )

def classify_reviews(reviews, wrap=None):
    """Use the baseline's classification functions and check their agreement."""
    label_function = wrap(label) if wrap else label
    star_function = wrap(star_class) if wrap else star_class
    classified = reviews.with_columns(
        # Apply the shared rules to each score and star rating, rather than
        # repeating their thresholds here. Both functions return text labels.
        pl.col("compound")
        .map_elements(label_function, return_dtype=pl.String)
        .alias("sentiment"),
        pl.col("stars")
        .map_elements(star_function, return_dtype=pl.String)
        .alias("star_sentiment"),
    )

    # Use a separate step because these two columns must exist before comparing
    # them. True means VADER and the customer's rating give the same class.
    return classified.with_columns(
        (pl.col("sentiment") == pl.col("star_sentiment")).alias("agree")
    )

def aggregate_reviews(reviews):
    """Group with Polars and return the shared business/month counters."""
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

    # Keep Polars grouping, then return the counters expected by the template.
    # The shared to_table function computes the final shares and means later.
    return {
        (business_id, month): {
            "n": n, "n_pos": n_pos, "n_neu": n_neu, "n_neg": n_neg,
            "sum": compound, "n_agree": n_agree,
        }
        for business_id, month, n, n_pos, n_neu, n_neg, compound, n_agree
        in counts.collect().iter_rows()
    }


def warm_up():
    """Prepare the actual Polars operations without touching the measured input."""
    examples = pl.DataFrame(WARMUP_RECORDS,
                            schema=["business_id", "month", "stars", "text"],
                            orient="row")
    to_table(aggregate_reviews(classify_reviews(score_reviews(examples))))


def warm_engine(engine, args):
    pass


def start_engine(args):
    if args.n_reviews is not None and args.n_reviews < 1:
        raise ValueError("--n-reviews must be at least 1")
    if args.repetition < 1:
        raise ValueError("--repetition must be at least 1")
    source, output, results = (
        Path(path).resolve() for path in (args.input, args.output, args.results)
    )
    if output == results:
        raise ValueError("--output and --results must be different files")
    for target in (output, results):
        if target == source or (source.is_dir() and target.is_relative_to(source)):
            raise ValueError("Output and results must be outside the input")
    if pl.thread_pool_size() != args.workers:
        raise ValueError("Set the Polars thread limit before importing Polars")
    if not args.profile:
        results.parent.mkdir(parents=True, exist_ok=True)
    return None


def run_engine(engine, args, profiles=None):
    stages = Timer(profiles)
    # Profiled runs only: Polars calls VADER from its own threads, which the stage profiler
    # of the main thread does not see before Python 3.12 (see ThreadProfiles).
    threads = (ThreadProfiles(profiles.directory, "score", python=args.profile == "python")
               if profiles else None)
    wrap = threads.wrap if threads else None
    with stages("read"):
        reviews = read_reviews(args.input, args.n_reviews)
    with stages("score"):
        scored = score_reviews(reviews, wrap)
        # Match the sequential engine: classification belongs to score_s.
        classified = classify_reviews(scored, wrap)
    if threads:
        threads.save()
    with stages("aggregate"):
        agg = aggregate_reviews(classified)
    if not agg:
        raise ValueError("The selected input has no reviews")
    stats = {
        "n_reviews": reviews.height,
        "read_s": stages.seconds["read"],
        "score_s": stages.seconds["score"],
        "aggregate_s": stages.seconds["aggregate"],
        # These are stage wall times, not summed work of individual threads.
        # The shared idle formula therefore cannot measure Polars thread idle.
        "idle_s": float("nan"),
    }
    return agg, stats


def stop_engine(engine):
    pass


# 5. MAIN: shared timing boundaries, output table and benchmark report.
def main():
    check_reference(args, VERSION)
    warm_up()  # fixed synthetic examples; before engine startup, untimed/unprofiled
    profiles = create_profiles(args)
    timer = Timer(profiles)
    with timer("startup"):
        engine = start_engine(args)
    try:
        warm_engine(engine, args)  # every worker ready; untimed/unprofiled
        with timer("compute"):
            agg, stats = run_engine(engine, args, profiles)
    finally:
        stop_engine(engine)
    with timer("table"):
        rows = to_table(agg)
    with timer("write"):
        write_table(rows, args.output)
    validate_output(args, VERSION)
    config = "scoring=map_elements"
    if profiles:
        profiles.finish(keep_worker_profiles=True)  # keep each thread's own score profile
    else:
        report(args, VERSION, timer, stats, IMPORT_S, config)

if __name__ == "__main__":
    main()
