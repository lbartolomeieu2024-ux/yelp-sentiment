"""Member E: Dask processes, built from B's shared run_template.py.

Read one Parquet part per task, score with the shared VADER code, then merge
partial counters in the driver. Use jobs/run.sbatch through submit_all.sh.
"""
import os
import sys
import time

_t0 = time.perf_counter()
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.run_common import (
    check_reference, validate_output, create_profiles, profile_stage, warm_up,
    Timer, parse_args, report, set_threads, write_table,
)

VERSION = "dask"

# 1. ARGUMENTS: common arguments come from B; only Dask options go here.
def add_options(parser):
    parser.add_argument("--max-in-flight", type=int, default=None,
                        help="outstanding tasks; default: twice the worker count")
    parser.add_argument("--batch-rows", type=int, default=4096,
                        help="rows decoded at once inside a Parquet task")
    parser.add_argument("--memory-limit", default=None,
                        help="per-worker limit, e.g. 2GiB; default: 75%% of Slurm memory / workers")
    parser.add_argument("--local-directory", default=None,
                        help="worker spill folder; default: Slurm temporary directory")


# Keep argument parsing in main so spawned workers and tests can import safely.
# This is the only structural change to the template's argument placement.
# 2. ENVIRONMENT: run before importing Dask, Arrow or other numeric libraries.
set_threads(1)
os.environ["ARROW_IO_THREADS"] = "1"

# 3. IMPORTS: counted in startup_s by the common report function.
from pathlib import Path
import warnings

import pyarrow as pa
import pyarrow.parquet as pq
from dask.distributed import Client, LocalCluster, as_completed

from src.aggregate import merge_into, process_batch, to_table
from src.timing import add_times, profiled_batch
from src.dask_checks import (
    consume_parts, memory_per_worker, validate_destinations,
    plan_parts as plan_input_parts,
)

pa.set_cpu_count(1)
pa.set_io_thread_count(1)
IMPORT_S = time.perf_counter() - _t0
COLUMNS = ["business_id", "month", "stars", "text"]

# 4. ENGINE: workers read and score; only the driver mutates the final table.
def plan_parts(input_path, n_reviews=None):
    return plan_input_parts(input_path, n_reviews, pq.read_metadata)


def read_part(path, limit, batch_rows):
    """Stream a part in small Arrow batches, never the complete review corpus."""
    # The generator stays streaming; optional worker profiles include opening,
    # decoding and Python tuple conversion in the read profile.
    with pq.ParquetFile(path) as parquet:
        remaining = limit
        for batch in parquet.iter_batches(batch_size=batch_rows, columns=COLUMNS,
                                          use_threads=False):
            count = min(remaining, batch.num_rows)
            values = batch.slice(0, count).to_pydict()
            yield from zip(*(values[column] for column in COLUMNS))
            remaining -= count
            if remaining == 0:
                break
        if remaining:
            raise ValueError(f"Parquet part changed after planning: {path}")


def score_part(path, limit, batch_rows, profile_dir=None):
    """Return counters and the review count, not all the review text."""
    return profiled_batch(process_batch, read_part(path, limit, batch_rows), profile_dir)



def start_engine(args):
    if args.batch_rows < 1 or args.repetition < 1:
        raise ValueError("--batch-rows and --repetition must be positive")
    if args.n_reviews is not None and args.n_reviews < 1:
        raise ValueError("--n-reviews must be positive")
    if args.max_in_flight is not None and args.max_in_flight < 1:
        raise ValueError("--max-in-flight must be positive")
    validate_destinations(args.input, args.output, args.results)
    Path(args.results).parent.mkdir(parents=True, exist_ok=True)
    cluster = LocalCluster(
        n_workers=args.workers, threads_per_worker=1, processes=True,
        host="127.0.0.1", dashboard_address=None, worker_dashboard_address=None,
        memory_limit=memory_per_worker(args),
        local_directory=args.local_directory or os.environ.get("SLURM_TMPDIR"),
    )
    client = None
    try:
        client = Client(cluster)
        client.wait_for_workers(args.workers)
    except BaseException:
        if client is not None:
            client.close()
        cluster.close()
        raise
    return client, cluster


def warm_worker():
    warm_up()
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)


def warm_engine(engine, args):
    engine[0].run(warm_worker)  # one untimed call in every live worker
    print(f"Dask ready: workers={args.workers}, memory_limit={memory_per_worker(args)}, "
          f"max_in_flight={args.max_in_flight or 2 * args.workers}", flush=True)


def engine_config(args):
    memory = args.memory_limit or ("slurm_75pct_per_worker" if os.environ.get("SLURM_MEM_PER_NODE") else "auto")
    window = (f"max_in_flight={args.max_in_flight}" if args.max_in_flight is not None
              else "max_in_flight_per_worker=2")
    return (f"batch_rows={args.batch_rows};memory_limit={memory};threads_per_worker=1;"
            f"partition=file;merge=driver_in_place;{window}")


def run_engine(engine, args, profiles=None):
    client, _ = engine
    parts = plan_parts(args.input, args.n_reviews)
    if len(parts) < args.workers:
        warnings.warn(f"Only {len(parts)} nonempty parts for {args.workers} workers; "
                      "use B's re-split input for scaling runs", stacklevel=2)
    # Each task owns its input and partial table. No mutation of cached Dask
    # task inputs: merge_into is called only on the driver's private total.
    total = {}
    stats = {"n_reviews": 0, "merge_s": 0.0}

    def accept(result):
        partial, times = result
        add_times(stats, times)
        with profile_stage(profiles, "merge"):
            t0 = time.perf_counter()
            merge_into(total, partial)
            stats["merge_s"] += time.perf_counter() - t0

    profile_dir = str(profiles.directory) if profiles else None

    def work(path, limit, batch_rows):
        return score_part(path, limit, batch_rows, profile_dir)

    consume_parts(client, parts, work, args.batch_rows,
                  args.max_in_flight or 2 * args.workers, as_completed, accept)
    if stats["n_reviews"] != sum(limit for _, limit in parts):
        raise ValueError("Processed review count differs from the input plan")
    return total, stats


def stop_engine(engine):
    client, cluster = engine
    try:
        client.close()
    finally:
        cluster.close()


# 5. MAIN: same timing boundaries, output and report as B's template.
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
    config = engine_config(args)
    if profiles:
        profiles.finish(keep_worker_profiles=True)  # keep each worker's own read/score profile
    else:
        report(args, VERSION, timer, stats, IMPORT_S, config)

if __name__ == "__main__":
    main()
