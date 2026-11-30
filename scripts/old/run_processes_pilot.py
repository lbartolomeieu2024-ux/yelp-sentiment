#!/usr/bin/env python
"""Process-pool version (Member D), pilot script.

This is the script of the pilot runs in results/pilot/ (jobs/old/processes.sbatch): it also writes
the pool-only metrics CSV (--extra). The version used in the comparison is
scripts/run_processes.py, built from scripts/run_template.py.

The main process cuts the file into byte ranges. Each worker process reads ITS
range, scores it and returns a small partial aggregate. The main process then
merges the partials. Only (path, start, end) travels to the workers.
"""
import os
import sys
import time

_t_start = time.perf_counter()   # clock starts before the heavy imports

# One thread per process: all the parallelism must come from the processes.
for _var in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "POLARS_MAX_THREADS"):
    os.environ[_var] = "1"

# add the repo folder to Python's import path, so "from src..." works
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from src.aggregate import merge, process_batch, to_table                 # noqa: E402
from src.io_utils import (append_result_row, ranges_for_batch_size,      # noqa: E402
                          read_reviews_range, split_byte_ranges)

STARTUP_S = time.perf_counter() - _t_start   # imports + VADER word list


class _Timed:
    """Wraps an iterator: counts the items and adds up the time spent reading them."""

    def __init__(self, iterable):
        self._it = iter(iterable)
        self.count = 0
        self.seconds = 0.0

    def __iter__(self):
        return self

    def __next__(self):
        t0 = time.perf_counter()
        try:
            item = next(self._it)
        finally:
            self.seconds += time.perf_counter() - t0
        self.count += 1
        return item


def score_range(path, start, end):
    """WORKER: read one byte range, score it, return a small partial result.

    It must be a top-level function so the pool can send it to the workers.
    Returns (partial_aggregate, n_reviews, read_seconds, score_seconds).
    """
    reader = _Timed(read_reviews_range(path, start, end))
    t0 = time.perf_counter()
    partial = process_batch(reader)
    total = time.perf_counter() - t0
    return partial, reader.count, reader.seconds, total - reader.seconds


def run_pool(path, workers, batch_bytes, start_method="fork", limit=None):
    """MAIN: cut the file, send the ranges to the pool, merge the partials AS THEY ARRIVE.

    Partials are merged in range order (same result every run) while the workers are
    still scoring later batches, so most of the merge time is hidden behind the scoring.
    """
    import multiprocessing
    from concurrent.futures import ProcessPoolExecutor

    ranges = ranges_for_batch_size(path, batch_bytes)   # [(start, end), ...]
    if limit is not None:                                # --n-reviews: only the first bytes
        ranges = [(st, min(en, limit)) for st, en in ranges if st < limit]
    ctx = multiprocessing.get_context(start_method)

    total, n_reviews, read_s, score_s, merge_s = {}, 0, 0.0, 0.0, 0.0
    t0 = time.perf_counter()
    with ProcessPoolExecutor(max_workers=workers, mp_context=ctx) as pool:
        futures = [pool.submit(score_range, path, s, e) for s, e in ranges]
        t1 = time.perf_counter()
        for i, f in enumerate(futures):                  # range order, not finishing order
            partial, n, r, sc = f.result()
            n_reviews += n
            read_s += r
            score_s += sc
            tm = time.perf_counter()
            merged = merge(total, partial)
            if merged is not None:                       # merge may return a new object
                total = merged
            merge_s += time.perf_counter() - tm
            futures[i] = f = partial = None              # free the partial result
    t2 = time.perf_counter()

    metrics = {
        "n_reviews": n_reviews,
        "read_s": read_s,                                # CPU-seconds, added over all workers
        "score_s": score_s,
        "submit_s": t1 - t0,
        "collect_s": t2 - t1,                            # waiting + merging (overlapped)
        "merge_s": merge_s,                              # time spent merging (inside collect)
        "n_batches": len(ranges),
    }
    return total, metrics


def node_load():
    """Load of the node over the last minute (same as the sequential script)."""
    try:
        return round(os.getloadavg()[0], 2)
    except OSError:
        return ""


def write_table(rows, path):
    import csv
    folder = os.path.dirname(path)
    if folder:
        os.makedirs(folder, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def byte_offset_after_lines(path, n):
    """Byte position where line number n ends (used for --n-reviews)."""
    with open(path, "rb") as f:
        for _ in range(n):
            if not f.readline():
                break
        return f.tell()


def append_extra(path, row):
    """Second CSV with the metrics that only the process pool has."""
    import csv
    folder = os.path.dirname(path)
    if folder:
        os.makedirs(folder, exist_ok=True)
    new = not os.path.exists(path)
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row.keys()))
        if new:
            w.writeheader()
        w.writerow(row)


def main():
    import argparse
    import datetime
    import platform

    p = argparse.ArgumentParser(description="Process-pool version (Member D)")
    p.add_argument("--input", required=True, help="Yelp reviews JSONL file")
    p.add_argument("--n-reviews", type=int, default=0, help="first N reviews only (0 = whole file)")
    p.add_argument("--workers", type=int, default=1, help="number of processes")
    p.add_argument("--batch-size", type=int, default=64 * 1024 * 1024, help="bytes per batch")
    p.add_argument("--start-method", choices=["fork", "spawn", "forkserver"], default="fork")
    p.add_argument("--output", default="results/tables/processes.csv", help="output table")
    p.add_argument("--results", default="results/processes.csv", help="CSV with one row per run")
    p.add_argument("--extra", default="results/processes_extra.csv", help="CSV with pool-only metrics")
    p.add_argument("--repetition", type=int, default=1, help="repetition number")
    args = p.parse_args()
    if args.workers < 1:
        p.error("--workers must be >= 1")

    path = os.path.expanduser(args.input)
    output = os.path.expanduser(args.output)
    load = node_load()
    limit = byte_offset_after_lines(path, args.n_reviews) if args.n_reviews > 0 else None

    names = ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "POLARS_MAX_THREADS")
    print("threads env:", {v: os.environ.get(v) for v in names})
    print(f"start method: {args.start_method} | workers: {args.workers} | batch: {args.batch_size} bytes")

    t0 = time.perf_counter()
    agg, m = run_pool(path, args.workers, args.batch_size, args.start_method, limit)
    t1 = time.perf_counter()
    rows = list(to_table(agg))
    t2 = time.perf_counter()
    write_table(rows, output)
    t3 = time.perf_counter()
    elapsed = t3 - t0                      # startup is NOT included: it is reported separately

    read_s, score_s = m["read_s"], m["score_s"]      # CPU-seconds, added over all workers
    aggregate_s = m["merge_s"] + (t2 - t1)
    write_s = t3 - t2
    print(f"{m['n_reviews']} reviews | startup {STARTUP_S:.2f}s | read {read_s:.3f}s | "
          f"score {score_s:.3f}s (cpu-s, all workers) | aggregate {aggregate_s:.3f}s | "
          f"write {write_s:.3f}s | total {elapsed:.3f}s | node load {load}")
    print(f"{len(rows)} rows | batches {m['n_batches']} | submit {m['submit_s']:.3f}s | "
          f"collect {m['collect_s']:.3f}s | merge {m['merge_s']:.3f}s")
    if args.n_reviews > 0 and m["n_reviews"] != args.n_reviews:
        print(f"WARNING: asked for {args.n_reviews} reviews but processed {m['n_reviews']}")

    slurm_id = os.environ.get("SLURM_JOB_ID", "")
    now = datetime.datetime.now().isoformat(timespec="seconds")
    append_result_row(args.results, {
        "version": "processes", "workers": args.workers, "n_reviews": m["n_reviews"],
        "repetition": args.repetition, "elapsed_s": round(elapsed, 3),
        "read_s": round(read_s, 3), "score_s": round(score_s, 3),
        "aggregate_s": round(aggregate_s, 4),
        "node": platform.node(), "slurm_job_id": slurm_id,
        "node_load": load, "date": now,
    })
    append_extra(os.path.expanduser(args.extra), {
        "version": "processes", "workers": args.workers, "repetition": args.repetition,
        "start_method": args.start_method, "batch_bytes": args.batch_size,
        "n_batches": m["n_batches"], "startup_s": round(STARTUP_S, 3),
        "submit_s": round(m["submit_s"], 4), "collect_s": round(m["collect_s"], 3),
        "merge_s": round(m["merge_s"], 4), "write_s": round(write_s, 4),
        "slurm_job_id": slurm_id,
    })


if __name__ == "__main__":
    main()
