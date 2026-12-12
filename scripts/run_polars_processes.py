"""Polars with spawned process workers, following the shared runner template.

Each process reads a distinct Parquet slice, applies the original Polars VADER
and classification functions, groups the slice and returns partial counters.
--workers is the process count; each process uses one computational thread.
The original threaded implementation stays in scripts/run_polars.py.
"""

import os
import sys
import time

_t0 = time.perf_counter()
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.run_common import (
    check_reference, validate_output, create_profiles,
    Timer, parse_args, report, set_threads, write_table,
)

VERSION = "polars_processes"

# 1. ARGUMENTS: common options come from run_common.
def add_options(parser):
    parser.add_argument("--batch-rows", type=int, default=1024,
                        help="maximum reviews per process task (default: 1024)")


# 2. ENVIRONMENT: one computational thread in the driver and every spawned worker.
set_threads(1)
# Keep imports safe for tests: importing this module does not parse their CLI.

# 3. IMPORTS: counted in startup_s by the common report function.
from pathlib import Path
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from contextlib import nullcontext
import multiprocessing
import warnings

import polars as pl

from src.aggregate import to_table, merge_into
from scripts.run_polars import score_reviews, classify_reviews, aggregate_reviews, warm_up
from src.syscall_profile import worker_profiles
from src.timing import write_worker_tables

IMPORT_S = time.perf_counter() - _t0

# 4. ENGINE: only process scheduling differs from the original Polars operations.

def plan_batches(input_path, n_reviews=None, batch_rows=1024):
    """Plan disjoint slices in sorted file order without reading review text."""
    if batch_rows < 1:
        raise ValueError("--batch-rows must be at least 1")
    if n_reviews is not None and n_reviews < 1:
        raise ValueError("--n-reviews must be at least 1")
    source = Path(input_path).expanduser()
    paths = sorted(source.glob("part-*.parquet")) if source.is_dir() else [source]
    if not paths or any(not path.is_file() for path in paths):
        raise ValueError(f"No Parquet input found: {source}")
    remaining, tasks = n_reviews, []
    for path in paths:
        count = pl.scan_parquet(path).select(pl.len()).collect().item()
        selected = count if remaining is None else min(count, remaining)
        tasks.extend((str(path), offset, min(batch_rows, selected - offset))
                     for offset in range(0, selected, batch_rows))
        if remaining is not None:
            remaining -= selected
            if remaining == 0:
                break
    if not tasks:
        raise ValueError("The selected input has no reviews")
    return tasks


_WORKER_PROFILE = None


def prepare_worker(gate, ready, profile_dir):
    """Start and warm every worker before the measured computation begins."""
    global _WORKER_PROFILE
    sys.setprofile(None)
    if pl.thread_pool_size() != 1:
        raise ValueError("Every Polars worker must use one computational thread")
    if not gate.wait(timeout=300):
        raise TimeoutError("Polars worker warm-up was not released")
    warm_up()
    if profile_dir is not None:
        _WORKER_PROFILE = worker_profiles(profile_dir)
    ready.wait(timeout=300)


def score_batch(task):
    """Read, score and group one slice; return counters, never review text."""
    path, offset, count = task
    stages = Timer(_WORKER_PROFILE)
    if _WORKER_PROFILE is not None:  # profiled runs only: task timestamps and CPU time
        start, cpu_begin = time.time(), time.process_time()
    begin = time.perf_counter()
    with stages("read"):
        reviews = (pl.scan_parquet(path)
                   .select("business_id", "month", "stars", "text")
                   .slice(offset, count).collect())
    if reviews.height != count:
        raise ValueError(f"Parquet input changed after planning: {path}")
    with stages("score"):
        classified = classify_reviews(score_reviews(reviews))
    with stages("aggregate"):
        partial = aggregate_reviews(classified)
    result = {"pid": os.getpid(), "n_reviews": count,
              "worker_busy_s": time.perf_counter() - begin, **stages.seconds}
    if _WORKER_PROFILE is not None:
        result.update(start_epoch_s=start, end_epoch_s=time.time(),
                      cpu_s=time.process_time() - cpu_begin)
        _WORKER_PROFILE.save_worker()
    return partial, result


def start_engine(args):
    profile_dir = (str(Path(args.profile_dir or (args.output + ".profiles/" + args.profile)))
                   if args.profile else None)
    if args.repetition < 1 or args.workers < 1 or args.batch_rows < 1:
        raise ValueError("Repetition, workers and batch rows must be positive")
    if args.n_reviews is not None and args.n_reviews < 1:
        raise ValueError("--n-reviews must be at least 1")
    allocated = os.environ.get("SLURM_CPUS_PER_TASK")
    if allocated is not None and args.workers > int(allocated):
        raise ValueError("Worker count exceeds the Slurm CPU allocation")
    source, output, results = (Path(path).resolve()
                               for path in (args.input, args.output, args.results))
    if output == results:
        raise ValueError("--output and --results must be different files")
    for target in (output, results):
        if target == source or (source.is_dir() and target.is_relative_to(source)):
            raise ValueError("Output and results must be outside the input")
    if pl.thread_pool_size() != 1:
        raise ValueError("Set the Polars thread limit before importing Polars")
    if not args.profile:
        results.parent.mkdir(parents=True, exist_ok=True)
    ctx = multiprocessing.get_context("spawn")
    gate, ready = ctx.Event(), ctx.Barrier(args.workers + 1)
    pool = ProcessPoolExecutor(max_workers=args.workers, mp_context=ctx,
                               initializer=prepare_worker,
                               initargs=(gate, ready, profile_dir))
    try:
        futures = [pool.submit(os.getpid) for _ in range(args.workers)]
    except BaseException:
        gate.set()
        ready.abort()
        pool.shutdown(cancel_futures=True)
        raise
    return pool, gate, ready, futures


def warm_engine(engine, args):
    _, gate, ready, futures = engine
    gate.set()
    ready.wait(timeout=300)
    for future in futures:
        future.result()
    print(f"Polars ready: processes={args.workers}, threads_per_process=1, "
          f"start_method=spawn, batch_rows={args.batch_rows}", flush=True)


def run_engine(engine, args, profiles=None):
    tasks = plan_batches(args.input, args.n_reviews, args.batch_rows)
    if len(tasks) < args.workers:
        warnings.warn(f"Only {len(tasks)} tasks for {args.workers} workers; "
                      "use smaller --batch-rows to exercise every process", stacklevel=2)
    pool = engine[0]
    remaining, pending = iter(tasks), deque()
    total, task_rows = {}, []
    stats = {"n_reviews": 0, "worker_busy_s": 0.0, "merge_s": 0.0}

    def submit_next():
        task = next(remaining, None)
        if task is not None:
            pending.append(pool.submit(score_batch, task))

    for _ in range(min(2 * args.workers, len(tasks))):
        submit_next()
    while pending:
        # Merge in input order for repeatable floating-point summation.
        partial, times = pending.popleft().result()
        submit_next()
        with profiles.stage("merge") if profiles else nullcontext():
            begin = time.perf_counter()
            merge_into(total, partial)
            stats["merge_s"] += time.perf_counter() - begin
        stats["n_reviews"] += times["n_reviews"]
        stats["worker_busy_s"] += times["worker_busy_s"]
        if profiles is not None:
            task_rows.append({
                "worker_pid": times["pid"], "n_reviews": times["n_reviews"],
                "start_epoch_s": f"{times['start_epoch_s']:.6f}", "end_epoch_s": f"{times['end_epoch_s']:.6f}",
                "read_s": times["read"], "score_s": times["score"], "aggregate_s": times["aggregate"],
                "busy_s": times["worker_busy_s"], "cpu_s": times["cpu_s"]})
    if stats["n_reviews"] != sum(count for _, _, count in tasks):
        raise ValueError("Processed review count differs from the input plan")
    if profiles is not None:
        # tasks.csv and workers.csv, with the columns shared by every profiled runner.
        write_worker_tables(profiles.directory, task_rows)
    # Worker stages overlap: never write their sum as driver elapsed stage time.
    return total, stats


def stop_engine(engine):
    if engine is not None:
        engine[0].shutdown(cancel_futures=True)


# 5. MAIN: shared timing boundaries, output table and benchmark report.
def main():
    args = parse_args(__doc__, add_arguments=add_options)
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
    config = (f"execution=processes;start_method=spawn;threads_per_process=1;"
              f"batch_rows={args.batch_rows};scoring=map_elements;merge=input_order")
    if profiles:
        if args.profile == "python":
            profiles.finish(keep_worker_profiles=True)
        else:
            profiles.finish()
    else:
        report(args, VERSION, timer, stats, IMPORT_S, config)

if __name__ == "__main__":
    main()
