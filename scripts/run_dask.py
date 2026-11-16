"""Score Yelp reviews in Dask processes and write the shared summary format."""

import argparse
import csv
import fcntl
import heapq
import os
import platform
import sys
import time
from contextlib import ExitStack
from datetime import datetime
from itertools import islice
from operator import getitem, itemgetter
from pathlib import Path
from tempfile import TemporaryDirectory
from zlib import crc32

import dask
import dask.dataframe as dd
import pandas as pd
import pyarrow.parquet as pq
from dask.distributed import Client, LocalCluster
from dask.utils import parse_bytes

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.aggregate import merge, process_batch, to_table
from src.io_utils import append_result_row

REVIEW_COLUMNS = ["business_id", "month", "stars", "text"]
TABLE_COLUMNS = [
    "business_id", "month", "n_reviews", "share_pos", "share_neu",
    "share_neg", "mean_compound", "agreement",
]
N_SHARDS = 16


def score_partition(frame, limit=None):
    records = frame[REVIEW_COLUMNS].itertuples(index=False, name=None)
    partial = process_batch(islice(records, limit))
    # A key always goes to the same shard, across files and worker processes.
    shards = [{} for _ in range(N_SHARDS)]
    for key, counts in partial.items():
        shard = crc32(key[0].encode("utf-8")) % N_SHARDS
        shards[shard][key] = counts
    return pd.Series(shards, name="partial", dtype=object)


def map_reviews(reviews, limit=None):
    return reviews.map_partitions(
        score_partition, limit, meta=("partial", "object"), clear_divisions=True,
    ).to_delayed()


def plan_partials(files, blocksize, n_reviews):
    """Read whole files adaptively and trim the last row group for prefix runs."""
    if n_reviews is None:
        whole_files = files
    else:
        whole_files = []
        for file in files:
            metadata = pq.read_metadata(file)
            if n_reviews < metadata.num_rows:
                break
            whole_files.append(file)
            n_reviews -= metadata.num_rows
            if n_reviews == 0:
                break

    partials = []
    if whole_files:
        reviews = dd.read_parquet(
            whole_files, columns=REVIEW_COLUMNS, index=False,
            blocksize=blocksize, split_row_groups="adaptive",
        )
        partials.extend(map_reviews(reviews))

    if n_reviews and len(whole_files) < len(files):
        tail = dd.read_parquet(
            file, columns=REVIEW_COLUMNS, index=False, split_row_groups=True,
        )
        for i in range(metadata.num_row_groups):
            rows = metadata.row_group(i).num_rows
            if n_reviews <= rows:
                if i:
                    partials.extend(map_reviews(tail.partitions[:i]))
                partials.extend(map_reviews(tail.partitions[i], n_reviews))
                break
            n_reviews -= rows
    return partials


def reduce_shard(partials, shard):
    """Merge pairs in a tree so independent reductions can run concurrently."""
    level = [dask.delayed(getitem)(part, shard) for part in partials]
    while len(level) > 1:
        pairs = zip(level[::2], level[1::2])
        merged = [dask.delayed(merge)(left, right) for left, right in pairs]
        level = merged + level[2 * len(merged):]
    return level[0]


def write_shard(aggregate, path):
    rows = to_table(aggregate)
    with open(path, "w", newline="", encoding="utf-8") as stream:
        csv.DictWriter(stream, fieldnames=TABLE_COLUMNS).writerows(rows)
    return path, sum(row["n_reviews"] for row in rows), len(rows)


def write_table(shards, temporary, output):
    """Merge sorted CSV shards a row at a time and replace the output atomically."""
    with ExitStack() as stack:
        streams = [
            stack.enter_context(open(path, newline="", encoding="utf-8"))
            for path, _, _ in shards
        ]
        result = stack.enter_context(temporary.open("w", newline="", encoding="utf-8"))
        writer = csv.writer(result)
        writer.writerow(TABLE_COLUMNS)
        readers = [csv.reader(stream) for stream in streams]
        writer.writerows(heapq.merge(*readers, key=itemgetter(0, 1)))
    temporary.replace(output)


def append_stages(path, row):
    with path.open("a", newline="", encoding="utf-8") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        writer = csv.DictWriter(stream, fieldnames=list(row))
        if os.fstat(stream.fileno()).st_size == 0:
            writer.writeheader()
        writer.writerow(row)
        # Closing the stream flushes the row before releasing the lock.


def run(args, files):
    with TemporaryDirectory(prefix=".dask-", dir=args.output.parent) as folder:
        start = time.perf_counter()
        with LocalCluster(
            n_workers=args.workers, threads_per_worker=1, processes=True,
            host="127.0.0.1", dashboard_address=None, worker_dashboard_address=None,
            memory_limit=args.memory_limit, local_directory=args.local_directory,
        ) as cluster, Client(cluster) as client:
            client.wait_for_workers(args.workers)
            ready = time.perf_counter()
            partials = plan_partials(files, args.blocksize, args.n_reviews)
            tasks = [
                dask.delayed(write_shard)(
                    reduce_shard(partials, shard), str(Path(folder) / f"shard-{shard}.csv"),
                )
                for shard in range(N_SHARDS)
            ]
            planned = time.perf_counter()
            print(f"workers={args.workers} partitions={len(partials)} "
                  f"blocksize={args.blocksize} memory_limit={args.memory_limit}", flush=True)
            shards = client.gather(client.compute(tasks))
            computed = time.perf_counter()
            write_table(shards, Path(folder) / "table.csv", args.output)
            finished = time.perf_counter()

    return {
        "n_reviews": sum(shard[1] for shard in shards),
        "n_groups": sum(shard[2] for shard in shards),
        "n_partitions": len(partials),
        "startup_s": ready - start,
        "graph_s": planned - ready,
        "compute_s": computed - planned,
        "write_s": finished - computed,
        "elapsed_s": finished - ready,
        "end_to_end_s": finished - start,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Parquet file or directory of part-*.parquet")
    parser.add_argument("--n-reviews", type=int, help="Use the first N reviews (default: all)")
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--blocksize", default="128MiB", help="Target uncompressed Parquet partition size")
    parser.add_argument("--memory-limit", default="2GiB", help="Memory limit per worker")
    parser.add_argument("--local-directory", help="Directory for Dask spill files")
    parser.add_argument("--repetition", type=int, default=1)
    parser.add_argument("--output", type=Path, default=Path("~/scratch/dask/table.csv"))
    parser.add_argument("--results", type=Path, default=Path("results/dask.csv"))
    parser.add_argument("--stages", type=Path, help="Stage timings CSV (default: alongside --results)")
    args = parser.parse_args()
    if min(args.workers, args.repetition) < 1 or (args.n_reviews is not None and args.n_reviews < 1):
        parser.error("--workers, --repetition and --n-reviews must be positive")
    try:
        if min(parse_bytes(args.blocksize), parse_bytes(args.memory_limit)) <= 0:
            parser.error("--blocksize and --memory-limit must be positive")
    except ValueError as exc:
        parser.error(str(exc))

    source = Path(args.input).expanduser().resolve()
    files = sorted(source.glob("part-*.parquet")) if source.is_dir() else [source]
    if not files or not all(file.is_file() for file in files):
        parser.error(f"No Parquet parts found at {source}")

    args.output = args.output.expanduser().resolve()
    args.results = args.results.expanduser().resolve()
    stages = args.stages or args.results.with_name(f"{args.results.stem}_stages.csv")
    stages = stages.expanduser().resolve()
    if len({args.output, args.results, stages}) != 3:
        parser.error("--output, --results and --stages must be distinct")
    for path in (args.output, args.results, stages):
        if path in files:
            parser.error(f"Output would overwrite input: {path}")
        path.parent.mkdir(parents=True, exist_ok=True)

    metadata = {
        "version": "dask", "workers": args.workers, "repetition": args.repetition,
        "node": platform.node(), "slurm_job_id": os.getenv("SLURM_JOB_ID", ""),
        "node_load": round(os.getloadavg()[0], 2),
        "date": datetime.now().isoformat(timespec="seconds"),
    }
    metrics = run(args, [str(file) for file in files])
    timings = {name: round(value, 6) for name, value in metrics.items()}
    # Lazy Parquet reads, scoring and reduction overlap in compute_s.
    # The shared CSV's per-stage fields are left blank for Dask.
    append_result_row(args.results, {**metadata, **timings})
    append_stages(stages, {
        **metadata, "blocksize": args.blocksize,
        "worker_memory": args.memory_limit, **timings,
    })
    print(" ".join(f"{name}={value}" for name, value in timings.items()))


if __name__ == "__main__":
    main()
