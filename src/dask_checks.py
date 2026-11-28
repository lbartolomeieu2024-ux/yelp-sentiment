"""Dask planning and safety checks; no model or Dask imports are needed here."""
import csv
import os
from pathlib import Path
from src.io_utils import RESULT_COLUMNS


def plan_parts(input_path, n_reviews, read_metadata):
    """Plan an exact sorted prefix, using Arrow's supplied metadata reader."""
    if n_reviews is not None and n_reviews < 1:
        raise ValueError('--n-reviews must be positive')
    source = Path(input_path).expanduser().resolve()
    files = sorted(source.glob('part-*.parquet')) if source.is_dir() else [source]
    if not files or any(not path.is_file() for path in files):
        raise ValueError(f'No Parquet parts found at {source}')
    tasks, remaining = [], n_reviews
    for path in files:
        rows = read_metadata(path).num_rows
        take = rows if remaining is None else min(rows, remaining)
        if take:
            tasks.append((str(path), take))
        if remaining is not None:
            remaining -= take
            if remaining == 0:
                break
    if not tasks:
        raise ValueError('The selected input has no reviews')
    return tasks


def memory_per_worker(args):
    """Reserve a quarter of Slurm memory for the driver and scheduler."""
    if args.memory_limit is not None:
        return args.memory_limit
    memory = os.environ.get('SLURM_MEM_PER_NODE')
    if memory:
        return f'{max(1, int(memory) * 3 // (4 * args.workers))}MiB'
    return 'auto'


def validate_destinations(input_path, output, results):
    """Reject overwritten inputs and old CSV schemas before starting workers."""
    source, output, results = (Path(p).expanduser().resolve()
                               for p in (input_path, output, results))
    for target in (output, results):
        if target == source or (source.is_dir() and target.is_relative_to(source)):
            raise ValueError('Output and results must be outside the input')
    if output == results:
        raise ValueError('Output table and timing CSV must be different files')
    if results.exists() and results.stat().st_size:
        with results.open(newline='', encoding='utf-8') as stream:
            if next(csv.reader(stream), None) != RESULT_COLUMNS:
                raise ValueError(f'{results} has a different CSV header; use a new results file '
                                 'instead of mixing pilot and final schemas')


def consume_parts(client, parts, work, batch_rows, max_in_flight, completed_factory, accept):
    """Submit a bounded window of tasks, merging each finished result promptly.

    Dask's as_completed and the driver's merge callback are supplied by the
    caller. Tests can exercise scheduling without claiming to run a cluster.
    """
    if max_in_flight < 1:
        raise ValueError('max_in_flight must be positive')
    pending, live = iter(parts), set()
    completed = completed_factory()

    def submit_next():
        try:
            path, limit = next(pending)
        except StopIteration:
            return
        future = client.submit(work, path, limit, batch_rows, pure=False)
        live.add(future)
        completed.add(future)

    try:
        for _ in range(min(max_in_flight, len(parts))):
            submit_next()
        for future in completed:
            live.remove(future)
            try:
                result = future.result()
                # Replace this completed task while the driver merges it.
                submit_next()
                accept(result)
                del result
            finally:
                future.release()
    finally:
        for future in live:
            future.release()
