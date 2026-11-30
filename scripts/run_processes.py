"""Process-pool version (Member D): read -> score -> aggregate with a pool of processes.

Built from scripts/run_template.py: only section 4 (the engine), the options of section 1
and VERSION differ. The main process cuts the JSON file into byte ranges of --batch-size
bytes. Each worker reads ITS range, scores it and returns a small partial table, so only
(path, start, end) travels to the workers. The main process merges the partials in range
order as they arrive, while the workers are still scoring later ranges.
The previous script (with the pool-only metrics CSV used for the pilot runs in
results/pilot/) is kept as scripts/old/run_processes_pilot.py.
"""
import os
import sys
import time

_t0 = time.perf_counter()  # the clock starts before the heavy imports, to measure the startup

# make "from src..." work when running "python scripts/run_processes.py"
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.run_common import (  # noqa: E402
    check_reference, validate_output,
    Timer, TimedIterator, parse_args, report, set_threads, write_table,
)

VERSION = "processes"  # written in the "version" column of the results CSV

# ---------------------------------------------------------------------------
# 1. ARGUMENTS (shared by all versions)
# Options that only this version has go in add_options. For example:
#     parser.add_argument("--batch-size", type=int, default=64)
# ---------------------------------------------------------------------------


def add_options(parser):
    parser.add_argument("--batch-size", type=int, default=64 * 1024 * 1024,
                        help="bytes of the JSON file per task (default 64 MiB)")
    parser.add_argument("--start-method", choices=["fork", "spawn", "forkserver"], default="fork",
                        help="how the pool creates its worker processes")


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
import multiprocessing  # noqa: E402
from concurrent.futures import ProcessPoolExecutor  # noqa: E402

from src.aggregate import merge_into, process_batch, to_table  # noqa: E402
from src.io_utils import ranges_for_batch_size, read_reviews_range  # noqa: E402
from src.timing import add_times, timed_batch  # noqa: E402

IMPORT_S = time.perf_counter() - _t0  # time spent on imports, reported as part of the startup

# ---------------------------------------------------------------------------
# 4. ENGINE: the ONLY part that changes between versions
#
# start_engine: create the pool or cluster (nothing to do for one process).
# run_engine:   read, score and merge. It must return two things:
#   agg   -> the counters dictionary that process_batch returns
#   stats -> a dictionary with "n_reviews", and optionally:
#            read_s, score_s, aggregate_s: work done inside the workers, added over all workers
#            merge_s: time spent in the main process combining partial results
# stop_engine:  close the pool or cluster.
# ---------------------------------------------------------------------------


def score_range(path, start, end):
    """WORKER: read one byte range, score it and return (partial table, times).

    It must be a top-level function so that the pool can send it to the workers.
    timed_batch splits the time of the batch into read_s and score_s; as in the
    sequential version, the counter updates are included in score_s.
    """
    return timed_batch(process_batch, read_reviews_range(path, start, end))


def byte_offset_after_lines(path, n):
    """Byte position where line number n ends (used for --n-reviews)."""
    with open(path, "rb") as f:
        for _ in range(n):
            if not f.readline():
                break
        return f.tell()


def start_engine(args):
    ctx = multiprocessing.get_context(args.start_method)
    pool = ProcessPoolExecutor(max_workers=args.workers, mp_context=ctx)
    # The pool only creates its processes at the first submit. One empty task here makes
    # the creation of the workers count as startup_s and not as compute_s.
    pool.submit(int).result()
    return pool


def run_engine(engine, args):
    ranges = ranges_for_batch_size(args.input, args.batch_size)  # [(start, end), ...]
    if args.n_reviews is not None:  # --n-reviews: only the bytes of the first N lines
        limit = byte_offset_after_lines(args.input, args.n_reviews)
        ranges = [(st, min(en, limit)) for st, en in ranges if st < limit]

    futures = [engine.submit(score_range, args.input, st, en) for st, en in ranges]
    agg, stats, merge_s = {}, {}, 0.0
    for i, f in enumerate(futures):  # range order, not finishing order: same table every run
        partial, times = f.result()
        add_times(stats, times)  # n_reviews, read_s, score_s added over all workers
        t0 = time.perf_counter()
        merge_into(agg, partial)  # in place: cost grows with the partial, not the total
        merge_s += time.perf_counter() - t0
        futures[i] = f = partial = None  # free the partial table
    stats["merge_s"] = merge_s
    return agg, stats


def stop_engine(engine):
    if engine is not None:
        engine.shutdown()


# ---------------------------------------------------------------------------
# 5. MAIN (identical in every version)
# ---------------------------------------------------------------------------
def main():
    check_reference(args, VERSION)
    timer = Timer()
    with timer("startup"):
        engine = start_engine(args)
    try:
        with timer("compute"):
            agg, stats = run_engine(engine, args)
    finally:
        stop_engine(engine)
    with timer("table"):
        rows = to_table(agg)
    with timer("write"):
        write_table(rows, args.output)
    validate_output(args, VERSION)
    config = f"batch_size={args.batch_size} start_method={args.start_method}"
    report(args, VERSION, timer, stats, IMPORT_S, config)


if __name__ == "__main__":
    main()
