"""Sequential baseline: read -> score -> aggregate the reviews on one core."""
import argparse
import csv
import os
import sys
import time
from itertools import islice

# add the repo folder to Python's import path, so "from src..." works
# when we run "python scripts/run_sequential.py" (Python only looks in scripts/ by default)
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.reader import read_reviews                  # noqa: E402  yields (business_id, month, stars, text)
from src.aggregate import process_batch, to_table    # noqa: E402  A: VADER scoring + counters per (business, month)


def records(path, n_reviews):
    """All reviews, or only the first n_reviews (our size knob)."""
    it = read_reviews(path)          # a generator: reads one line at a time, never the whole file
    if n_reviews is None:
        return it
    return islice(it, n_reviews)     # stops after n_reviews lines


def write_table(rows, path):
    """Write the final table (one row per business and month) to a CSV."""
    folder = os.path.dirname(os.path.abspath(path))
    os.makedirs(folder, exist_ok=True)                 # create the folder if it does not exist
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", required=True, help="JSON-lines review file")
    p.add_argument("--n-reviews", type=int, default=None, help="use only the first N reviews (default: all)")
    p.add_argument("--workers", type=int, default=1, help="always 1 for the sequential version")
    p.add_argument("--output", default="results/tables/sequential.csv", help="where to write the output table")
    args = p.parse_args()

    if args.workers != 1:
        p.error("the sequential baseline always uses 1 worker")

    path = os.path.expanduser(args.input)      # turns "~/..." into "/home/pc84/..." (needed inside job scripts)
    output = os.path.expanduser(args.output)

    t0 = time.perf_counter()
    agg = process_batch(records(path, args.n_reviews))   # read + VADER + counters, one review at a time
    t1 = time.perf_counter()
    rows = to_table(agg)                                  # shares and means per (business, month), sorted
    t2 = time.perf_counter()
    write_table(rows, output)
    t3 = time.perf_counter()

    n = sum(r["n_reviews"] for r in rows)
    print(f"{n} reviews -> {len(rows)} (business, month) rows")
    print(f"read+score {t1 - t0:.2f}s | aggregate {t2 - t1:.3f}s | write {t3 - t2:.3f}s | total {t3 - t0:.2f}s")


if __name__ == "__main__":
    main()