"""TEMPLATE for every version script (sequential, processes, Dask, Polars).

HOW TO USE: copy this file to scripts/run_<version>.py and change ONLY
section 4 (the engine), plus the docstring and VERSION. Sections 1, 2, 3 and 5
are the same in every version, so that the measurements of the four versions
are comparable.

The example engine below is the sequential one: it reads the reviews one by
one and scores them in a single process.
"""
import os
import sys
import time

_t0 = time.perf_counter()  # the clock starts before the heavy imports, to measure the startup

# make "from src..." work when running "python scripts/run_template.py"
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.run_common import (  # noqa: E402
    check_reference, validate_output, Profiles, profile_stage, warm_up,
    Timer, TimedIterator, parse_args, report, set_threads, write_table,
)

VERSION = "template"  # written in the "version" column of the results CSV

# ---------------------------------------------------------------------------
# 1. ARGUMENTS (shared by all versions)
# Options that only this version has go in add_options. For example:
#     parser.add_argument("--batch-size", type=int, default=64)
# ---------------------------------------------------------------------------


def add_options(parser):
    pass


args = parse_args(__doc__, add_arguments=add_options)

# ---------------------------------------------------------------------------
# 2. ENVIRONMENT (must run before importing numpy, polars or dask)
# One thread per process: all the parallelism has to come from the workers.
# The Polars version uses set_threads(args.workers) instead.
# ---------------------------------------------------------------------------
set_threads(1)

# ---------------------------------------------------------------------------
# 3. IMPORTS (what this version needs)
# ---------------------------------------------------------------------------
from itertools import islice  # noqa: E402

from src.aggregate import process_batch, to_table  # noqa: E402
from src.reader import read_reviews  # noqa: E402

IMPORT_S = time.perf_counter() - _t0  # time spent on imports, reported as part of the startup

# ---------------------------------------------------------------------------
# 4. ENGINE: the ONLY part that changes between versions
#
# start_engine: create the pool or cluster (nothing to do for one process).
# run_engine:   read, score and merge. It must return two things:
#   agg   -> the counters dictionary that process_batch returns
#   stats -> a dictionary with "n_reviews", and optionally:
#            read_s, score_s, aggregate_s: separately measurable elapsed stages; otherwise omitted
#            merge_s: time spent in the main process combining partial results
# stop_engine:  close the pool or cluster.
# ---------------------------------------------------------------------------


def start_engine(args):
    return None


def run_engine(engine, args, profiles=None):
    reader = TimedIterator(islice(read_reviews(args.input), args.n_reviews), profiles)
    t0 = time.perf_counter()
    with profile_stage(profiles, "score"):
        agg = process_batch(reader)  # read + VADER + counters, one review at a time
    busy = time.perf_counter() - t0
    # process_batch scores and updates the counters in the same loop,
    # so the counter updates are included in score_s here.
    stats = {"n_reviews": reader.count, "read_s": reader.seconds,
             "score_s": busy - reader.seconds}
    return agg, stats


def warm_engine(engine, args):
    pass


def stop_engine(engine):
    pass


# ---------------------------------------------------------------------------
# 5. MAIN (identical in every version)
# ---------------------------------------------------------------------------
def main():
    check_reference(args, VERSION)
    warm_up()  # fixed synthetic examples; before engine startup, untimed/unprofiled
    profiles = Profiles(args.profile_dir or args.output + ".profiles") if args.profile else None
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
    config = ""
    if profiles:
        profiles.finish()
    else:
        report(args, VERSION, timer, stats, IMPORT_S, config)

if __name__ == "__main__":
    main()
