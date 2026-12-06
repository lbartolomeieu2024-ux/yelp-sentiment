"""Shared helpers for every version script (sequential, processes, Dask, Polars).

Everything that must be identical across versions lives here, so that differences
in the measurements come from the technique and not from the scaffolding.
"""
import argparse
import csv
import math
import os
import platform
from datetime import datetime

from src.io_utils import append_result_row
from src.validation import validate_table
# The timing code lives in src/timing.py, one copy for every version. Timer and TimedIterator are
# imported here so that "from src.run_common import Timer, TimedIterator" keeps working.
from src.timing import Profiles, Timer, TimedIterator, profile_stage  # noqa: F401


def parse_args(description="", add_arguments=None):
    """Read the command-line arguments shared by all versions.

    add_arguments: optional function that receives the parser, to add
    version-specific options (for example a batch size).
    """
    p = argparse.ArgumentParser(description=description)
    p.add_argument("--input", required=True, help="review file (JSON lines or Parquet)")
    p.add_argument("--n-reviews", type=int, default=None, help="use only the first N reviews (default: all)")
    p.add_argument("--workers", type=int, default=1, help="number of workers (processes or threads)")
    p.add_argument("--output", default="results/tables/out.csv", help="where to write the output table")
    p.add_argument("--results", default="results/final/runs.csv", help="CSV that gets one row per run")
    p.add_argument("--reference", default=None,
                   help="sequential one-worker summary for the same reviews; required for candidate runs")
    p.add_argument("--repetition", type=int, default=1, help="repetition number (1-5)")
    p.add_argument("--cache", choices=["warm", "cold"], default="warm", help="page cache state at start (set by whoever launches the run)")
    p.add_argument("--profile", nargs="?", const="python", choices=["python", "syscalls"],
                   help="profile each stage using Python calls or syscalls; omit for benchmark timings")
    p.add_argument("--profile-dir", default=None, help="optional directory for stage profiles")
    if add_arguments:
        add_arguments(p)
    args = p.parse_args()
    if args.workers < 1:
        p.error("--workers must be at least 1")
    # expand "~" so that the paths also work inside job scripts
    args.input = os.path.expanduser(args.input)
    args.output = os.path.expanduser(args.output)
    args.results = os.path.expanduser(args.results)
    if args.profile_dir is not None:
        args.profile_dir = os.path.expanduser(args.profile_dir)
    if args.reference is not None:
        args.reference = os.path.expanduser(args.reference)
    if args.profile == "syscalls":
        from src.syscall_profile import launch_if_needed
        launch_if_needed(args)
    return args


def create_profiles(args):
    """Use one profiling mode and output-directory rule for every runner."""
    if not args.profile:
        return None
    directory = args.profile_dir or os.path.join(args.output + ".profiles", args.profile)
    if args.profile == "syscalls":
        from src.syscall_profile import SyscallProfiles
        return SyscallProfiles(directory)
    return Profiles(directory)


def check_reference(args, version):
    """Reject missing references before processing and protect them from overwrite."""
    from pathlib import Path

    if args.reference is None:
        if version != "sequential":
            raise ValueError("--reference is required: first run sequential with --workers 1 "
                             "on the same reviews")
        return
    reference = Path(args.reference).resolve()
    if not reference.is_file():
        raise ValueError(f"Sequential reference not found: {reference}")
    if reference in (Path(args.output).resolve(), Path(args.results).resolve()):
        raise ValueError("Output and timing paths must not overwrite the sequential reference")


def validate_output(args, version):
    """Validate after writing, outside timers, before a timing row is recorded."""
    if args.reference is None:
        if version != "sequential":
            raise ValueError("--reference is required for candidate runs")
        print(f"REFERENCE CREATED: {args.output} (sequential, one worker)")
    else:
        validate_table(args.reference, args.output)


THREAD_VARS = ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "POLARS_MAX_THREADS")

WARMUP_RECORDS = (
    ("warmup", "2000-01", 5, "Excellent friendly service."),
    ("warmup", "2000-01", 1, "Very bad service."),
    ("warmup", "2000-02", 3, "A table and a chair."),
)


def warm_up():
    """Prepare scoring and counters on fixed examples, without reading the input."""
    from src.aggregate import process_batch, to_table
    to_table(process_batch(WARMUP_RECORDS))


def set_threads(n):
    """Limit the hidden threads of the numeric libraries to n per process.

    Call it BEFORE importing numpy, polars or dask: they read these variables
    when they are imported. Versions that parallelise with processes use 1, so
    that all the parallelism comes from the workers; the Polars version uses
    its --workers value.
    """
    for var in THREAD_VARS:
        os.environ[var] = str(n)


def node_load():
    """Load of the node over the last minute (above the number of CPUs = shared cores)."""
    try:
        return round(os.getloadavg()[0], 2)
    except OSError:
        return ""


def write_table(rows, path):
    """Write the final table (one row per business and month) to a CSV."""
    folder = os.path.dirname(os.path.abspath(path))
    os.makedirs(folder, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def report(args, version, timer, stats, import_s, config=""):
    """Print the summary of one run and append one row to the results CSV.

    stats must contain n_reviews. Available read_s/score_s/aggregate_s values
    remain elapsed stages; overlapping parallel subdivisions remain NaN.
    Parallel workers return an internal worker_busy_s sum, used only to compute
    idle_s = workers x compute_s - worker_busy_s. These are worker-seconds
    outside task bodies, not CPU inactivity: waiting inside tasks counts as busy.
    worker_busy_s is not written to the CSV. An explicit idle_s takes precedence;
    without either measurement, idle_s remains NaN (including sequential runs).
    import_s is the time spent on imports. config is a short text with the
    options that only this version has (for example "batch=64MiB").
    """
    t = timer.seconds
    compute, table, write = t["compute"], t["table"], t["write"]
    elapsed = compute + table + write          # startup is NOT included
    startup = import_s + t.get("startup", 0.0)  # imports + creating the pool or cluster
    read_s = stats.get("read_s", float("nan"))
    score_s = stats.get("score_s", float("nan"))
    aggregate_s = stats.get("aggregate_s", float("nan"))
    merge_s = stats.get("merge_s", 0.0)
    if "idle_s" in stats:                      # the runner measured (or refused) it itself
        idle_s = stats["idle_s"]
    else:
        busy = stats.get("worker_busy_s")
        idle_s = (max(0.0, args.workers * compute - busy)
                  if busy is not None and math.isfinite(busy) and busy >= 0
                  else float("nan"))
    load = node_load()
    config = "timing=elapsed;warmup=synthetic" + (f";{config}" if config else "")

    print(f"{version} | {stats['n_reviews']} reviews | workers {args.workers} | startup {startup:.2f}s"
          f" | compute {compute:.3f}s | table {table:.3f}s | write {write:.3f}s | total {elapsed:.3f}s"
          f" | merge {merge_s:.3f}s | idle {idle_s:.1f}s | node load {load}")

    append_result_row(args.results, {
        "version": version, "workers": args.workers, "n_reviews": stats["n_reviews"],
        "repetition": args.repetition, "elapsed_s": round(elapsed, 3),
        "read_s": round(read_s, 3), "score_s": round(score_s, 3), "aggregate_s": round(aggregate_s, 4),
        "startup_s": round(startup, 3), "compute_s": round(compute, 3), "merge_s": round(merge_s, 4),
        "table_s": round(table, 3), "write_s": round(write, 3), "idle_s": round(idle_s, 3),
        "config": config, "cache": args.cache, "cpus": os.environ.get("SLURM_CPUS_PER_TASK", ""),
        "node": platform.node(), "slurm_job_id": os.environ.get("SLURM_JOB_ID", ""),
        "node_load": load, "date": datetime.now().isoformat(timespec="seconds"),
    })
