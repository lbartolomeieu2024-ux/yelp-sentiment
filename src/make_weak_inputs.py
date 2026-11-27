"""Create the inputs of the weak-scaling experiment and check them.

For every number of workers p, this module makes a random sample of p x n
reviews of the full file, where n is the number of reviews per worker. Each
sample is saved as JSON lines for the sequential and process-pool versions, and
as Parquet parts for the Dask and Polars versions. Both copies are checked, and
every problem size is written down in a manifest (inputs.csv).

The problem grows with the workers: workers x n reviews, so every worker gets
the same amount of work. The sample is random and not "the first N lines", so
the reviews of every size have the same mix of lengths, and VADER costs the
same per review at every size. The seed makes the samples reproducible.
"""

import argparse
import csv
import glob
import hashlib
import os
import platform
import time
from datetime import date, datetime

import polars as pl

# Reuse Member B's modules. append_result_row adds one row to a results CSV
# safely, make_sample takes a reproducible random sample of N reviews, and
# convert turns JSON lines into Parquet parts, one part per byte range.
from src.io_utils import append_result_row
from src.make_sample import make_sample
from src.to_parquet import convert

# These are the columns of the manifest, which has one row per problem size.
MANIFEST_COLUMNS = ["workers", "n_reviews", "seed", "json_file", "json_bytes", "bytes_per_review", "sha256",
                    "parquet_dir", "parquet_parts", "parquet_rows", "source", "source_lines",
                    "node", "slurm_job_id", "date"]


def input_paths(data_dir, n_reviews):
    """Return the names of the two inputs of one problem size."""
    # The same names are used by jobs/submit_weak.sh. The JSON file is for the
    # sequential and process-pool versions; the folder is for Dask and Polars.
    return (os.path.join(data_dir, f"weak_{n_reviews}.json"),
            os.path.join(data_dir, f"weak_{n_reviews}_parquet"))


def make_input(full_path, data_dir, workers, n_per_worker, seed, parts_per_worker, conversion_csv):
    """Make and check the JSON sample and the Parquet folder for one worker count."""
    # The problem has workers x n_per_worker reviews. make_sample keeps the
    # order of the full file.
    n = workers * n_per_worker
    json_path, parquet_dir = input_paths(data_dir, n)
    os.makedirs(data_dir, exist_ok=True)
    total, written = make_sample(full_path, json_path, n, seed)

    # Make the Parquet version with parts_per_worker parts for each worker, so
    # no worker is left without a part. Remove parts left by an earlier run.
    parts = workers * parts_per_worker
    for old in glob.glob(os.path.join(parquet_dir, "part-*.parquet")):
        os.remove(old)

    # chunk_bytes is size / parts rounded up: the bytes of JSON that go into
    # one part.
    size = os.path.getsize(json_path)
    chunk_bytes = -(-size // parts)
    t0 = time.perf_counter()
    n_rows, t_read, t_write, n_parts = convert(json_path, parquet_dir, chunk_bytes)
    elapsed = time.perf_counter() - t0

    # Log the same row that src/to_parquet.py logs for the full file.
    append_result_row(conversion_csv, {
        "version": "to_parquet", "workers": 1, "n_reviews": n_rows, "repetition": 1,
        "elapsed_s": round(elapsed, 3), "read_s": round(t_read, 3), "write_s": round(t_write, 3),
        "config": f"chunk_mb={chunk_bytes / 2**20:.3g}; parts={n_parts}",
        "cpus": os.environ.get("SLURM_CPUS_PER_TASK", ""), "node": platform.node(),
        "slurm_job_id": os.environ.get("SLURM_JOB_ID", ""), "date": date.today().isoformat(),
    })

    # Check that the sample has exactly n reviews, that the Parquet read back
    # from disk has the same n, and that there are enough parts.
    rows_on_disk = pl.scan_parquet(os.path.join(parquet_dir, "part-*.parquet")).select(pl.len()).collect().item()
    if written != n or n_rows != n or rows_on_disk != n:
        raise ValueError(f"{json_path}: expected {n} reviews, sample has {written}, "
                         f"Parquet has {n_rows} (read back from disk: {rows_on_disk})")
    if n_parts < workers:
        raise ValueError(f"{parquet_dir}: {n_parts} parts cannot keep {workers} workers busy")

    # Compute a fingerprint of the sample: the same seed must give the same
    # file.
    sha = hashlib.sha256()
    with open(json_path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            sha.update(block)
    return {
        "workers": workers, "n_reviews": n, "seed": seed,
        "json_file": json_path, "json_bytes": size, "bytes_per_review": round(size / n, 1),
        "sha256": sha.hexdigest()[:16],
        "parquet_dir": parquet_dir, "parquet_parts": n_parts, "parquet_rows": rows_on_disk,
        "source": full_path, "source_lines": total,
        "node": platform.node(), "slurm_job_id": os.environ.get("SLURM_JOB_ID", ""),
        "date": datetime.now().isoformat(timespec="seconds"),
    }


def write_manifest(path, rows):
    """Write the manifest, with one row per problem size."""
    # The data itself cannot go to GitHub (Yelp licence, docs/license.md), so
    # the manifest is what documents the inputs.
    old = []
    if os.path.exists(path):
        with open(path, newline="") as f:
            old = list(csv.DictReader(f))

    # A size that is made again replaces its old row. The rows are sorted by
    # their number of reviews.
    made_now = {str(row["n_reviews"]) for row in rows}
    kept = [row for row in old if row["n_reviews"] not in made_now]
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=MANIFEST_COLUMNS, lineterminator="\n", restval="", extrasaction="ignore")
        w.writeheader()
        w.writerows(sorted(kept + rows, key=lambda row: int(row["n_reviews"])))


def main():
    # Define the command-line options: the full file, where the inputs and the
    # manifest go, the worker counts, and the reviews per worker.
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--full", required=True, help="the full review file (JSON lines)")
    p.add_argument("--data-dir", required=True, help="folder for the samples and the Parquet folders (not in Git)")
    p.add_argument("--out", default="results_test/weak", help="folder for inputs.csv and conversion.csv")
    p.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4, 8, 16, 32], help="worker counts")
    p.add_argument("--n-per-worker", type=int, required=True, help="reviews per worker (200000 in the real experiment)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--parts-per-worker", type=int, default=4, help="Parquet parts per worker")
    a = p.parse_args()
    full, data_dir, out = (os.path.expanduser(x) for x in (a.full, a.data_dir, a.out))
    os.makedirs(out, exist_ok=True)

    # Make the inputs of every worker count, and print each size as soon as it
    # is ready.
    rows = []
    for workers in a.workers:
        row = make_input(full, data_dir, workers, a.n_per_worker, a.seed, a.parts_per_worker,
                         os.path.join(out, "conversion.csv"))
        rows.append(row)
        print(f"workers {workers:>2}: {row['n_reviews']:>9,} reviews | {row['json_bytes'] / 2**20:8.1f} MiB | "
              f"{row['bytes_per_review']:7.1f} bytes per review | {row['parquet_parts']} Parquet parts", flush=True)
    write_manifest(os.path.join(out, "inputs.csv"), rows)

    # Equal sizes per review mean the same mix of reviews at every problem
    # size.
    per_review = [row["bytes_per_review"] for row in rows]
    print(f"bytes per review between {min(per_review)} and {max(per_review)} "
          f"({100 * (max(per_review) - min(per_review)) / min(per_review):.1f} % apart) | manifest: {os.path.join(out, 'inputs.csv')}")


# Run the program only when this file is executed directly. Importing its
# functions from a test should not create any input files.
if __name__ == "__main__":
    main()
