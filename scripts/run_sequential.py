"""Sequential baseline: read -> score -> aggregate the reviews on one core."""
import argparse
import os
import sys
import time
from itertools import islice

# add the repo folder to Python's import path, so "from src..." works
# when we run "python scripts/run_sequential.py" (Python only looks in scripts/ by default)
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.reader import read_reviews  # noqa: E402  (yields (business_id, month, stars, text))


def records(path, n_reviews):
    """All reviews, or only the first n_reviews (our size knob)."""
    it = read_reviews(path)          # a generator: reads one line at a time, never the whole file
    if n_reviews is None:
        return it
    return islice(it, n_reviews)     # stops after n_reviews lines


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", required=True, help="JSON-lines review file")
    p.add_argument("--n-reviews", type=int, default=None, help="use only the first N reviews (default: all)")
    p.add_argument("--workers", type=int, default=1, help="always 1 for the sequential version")
    p.add_argument("--output", default="results/tables/sequential.csv", help="where to write the output table")
    args = p.parse_args()

    if args.workers != 1:
        p.error("the sequential baseline always uses 1 worker")

    path = os.path.expanduser(args.input)    # turns "~/..." into "/home/pc84/..." (needed inside job scripts)

    print("first record:", next(records(path, 1)))

    t0 = time.perf_counter()
    n = 0
    for _ in records(path, args.n_reviews):
        n += 1
    read_s = time.perf_counter() - t0
    print(f"read {n} reviews in {read_s:.3f}s ({n / read_s:.0f} reviews/s)")


if __name__ == "__main__":
    main()