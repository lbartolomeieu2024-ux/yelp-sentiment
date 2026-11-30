"""Time the merge step alone: merge against the in-place merge_into.

merge builds a new table on every call, whereas merge_into adds into the same
table. This script builds partial tables shaped like the ones of the full Yelp
file (80 batches, a final table of about 3.4 million (business, month) keys),
merges them with both functions of src/aggregate.py, and checks that the two
final tables are identical. It reads no reviews and does not use VADER: only
the merge is timed.

Usage (from the repository root)
--------------------------------
The full size needs about 4 GB and several minutes, so run it as a job:
  python scripts/analysis/bench_merge.py --scale 0.1
  sbatch -p cpu -c 2 --mem=8G -t 30 -o slurm-merge-bench-%j.out \
      --wrap ".venv/bin/python scripts/analysis/bench_merge.py --results results/final/merge_bench.csv"
"""

import argparse
import csv
import os
import platform
import random
import sys
import time
from collections import Counter
from datetime import datetime

# Add the repository root to Python's import path, so that "from src..." works
# when this file is run as python scripts/analysis/bench_merge.py.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from src.aggregate import empty_row, merge, merge_into  # noqa: E402

# These are the columns of the optional results CSV, which gets one row per run.
COLUMNS = ["batches", "reviews", "keys", "merge_s", "merge_into_s", "times_faster", "identical",
           "node", "slurm_job_id", "date"]


def partials(n_batches, n_reviews, key_space, seed):
    """Build the partial tables one at a time, like batches returned by workers."""
    # Every review gets a random key; the seed gives the same sequence in every
    # call. Keys and rows are new objects in every partial, as they are when a
    # partial arrives from another process.
    rng = random.Random(seed)
    per_batch = n_reviews // n_batches
    for _ in range(n_batches):
        # Count the reviews per key in this batch.
        counts = Counter(rng.randrange(key_space) for _ in range(per_batch))
        partial = {}
        for key_id, n in counts.items():
            row = empty_row()
            row["n"] = row["n_pos"] = row["n_agree"] = n
            row["sum"] = 0.25 * n

            # Use an identifier of 22 characters, like a Yelp business_id.
            partial[(f"{key_id:022d}", f"20{key_id % 20:02d}-{1 + key_id % 12:02d}")] = row
        yield partial


def time_merge(function, n_batches, n_reviews, key_space, seed):
    """Merge all the partials into one table; return it and the seconds spent."""
    # Only the calls to the merge function are timed, not the building of the
    # partials. merge returns a new table, and merge_into returns the same one.
    total, seconds = {}, 0.0
    for partial in partials(n_batches, n_reviews, key_space, seed):
        t0 = time.perf_counter()
        total = function(total, partial)
        seconds += time.perf_counter() - t0
    return total, seconds


def main():
    # Define the command-line options. The defaults reproduce the shape of the
    # full file, and --scale shrinks it for a quick test.
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--batches", type=int, default=80, help="number of partial tables (the full file has 80 batches of 64 MiB)")
    p.add_argument("--reviews", type=int, default=6_990_280, help="number of reviews (default: the full file)")
    p.add_argument("--key-space", type=int, default=4_200_000,
                   help="number of possible keys; 4.2 million gives a final table of about 3.4 million keys")
    p.add_argument("--scale", type=float, default=1.0, help="multiplies --reviews and --key-space (0.1 for a quick test)")
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--results", default=None, help="CSV that gets one row per run (default: only print)")
    args = p.parse_args()

    # Round the number of reviews down, so every batch has the same number.
    key_space = int(args.key_space * args.scale)
    n_reviews = int(args.reviews * args.scale) // args.batches * args.batches

    # Time the old way first (it needs the most memory), then the new way, on
    # exactly the same partials.
    old, merge_s = time_merge(merge, args.batches, n_reviews, key_space, args.seed)
    print(f"merge       {merge_s:9.3f} s  ({args.batches} partials, {len(old):,} keys in the final table)", flush=True)
    new, merge_into_s = time_merge(merge_into, args.batches, n_reviews, key_space, args.seed)
    print(f"merge_into  {merge_into_s:9.3f} s", flush=True)

    # Both tables must be identical: the same keys, the same counts, and the
    # same sums. The sums are exactly equal, because both add in the same order.
    identical = old == new
    print(f"identical tables: {identical} | merge_into is {merge_s / merge_into_s:.1f} times faster")

    # Append one row to the results CSV when a path was given.
    if args.results:
        path = os.path.expanduser(args.results)
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        new_file = not os.path.exists(path)
        with open(path, "a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=COLUMNS, lineterminator="\n")
            if new_file:
                w.writeheader()
            w.writerow({
                "batches": args.batches, "reviews": n_reviews, "keys": len(new),
                "merge_s": round(merge_s, 3), "merge_into_s": round(merge_into_s, 3),
                "times_faster": round(merge_s / merge_into_s, 1), "identical": identical,
                "node": platform.node(), "slurm_job_id": os.environ.get("SLURM_JOB_ID", ""),
                "date": datetime.now().isoformat(timespec="seconds"),
            })
    if not identical:
        sys.exit("ERROR: merge and merge_into gave different tables")


# Run the benchmark only when this file is executed directly. Importing its
# functions should not start building or merging tables.
if __name__ == "__main__":
    main()
