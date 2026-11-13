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


class TimedReader:
    """Wraps the review generator and adds up the time spent producing each review (read + JSON parse).

    process_batch asks for one review, scores it, then asks for the next one, so reading and scoring
    are mixed in the same loop. Timing every "give me the next review" separates them.
    Cost: two clock reads per review (~0.1 microseconds), tiny next to VADER (~50-500 microseconds).
    """

    def __init__(self, reviews):
        self._it = iter(reviews)
        self.seconds = 0.0           # total reading time
        self.count = 0               # how many reviews were read

    def __iter__(self):
        return self

    def __next__(self):
        t0 = time.perf_counter()
        try:
            review = next(self._it)  # this is the reading: one line from the file + JSON parse
        finally:
            self.seconds += time.perf_counter() - t0
        self.count += 1
        return review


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

    reader = TimedReader(records(path, args.n_reviews))
    t0 = time.perf_counter()
    agg = process_batch(reader)                # read + VADER + counters, one review at a time
    t1 = time.perf_counter()
    rows = to_table(agg)                       # shares and means per (business, month), sorted
    t2 = time.perf_counter()
    write_table(rows, output)
    t3 = time.perf_counter()

    read_s = reader.seconds
    score_s = (t1 - t0) - read_s               # everything in process_batch that is not reading
    aggregate_s = t2 - t1
    write_s = t3 - t2
    total = t3 - t0

    print(f"{reader.count} reviews -> {len(rows)} (business, month) rows")
    print(f"read {read_s:.3f}s | score {score_s:.3f}s | aggregate {aggregate_s:.3f}s "
          f"| write {write_s:.3f}s | total {total:.3f}s")
    print(f"shares: read {100 * read_s / total:.1f}% | score {100 * score_s / total:.1f}% "
          f"| aggregate+write {100 * (aggregate_s + write_s) / total:.1f}%")
    print(f"VADER speed: {reader.count / score_s:.0f} reviews/s")


if __name__ == "__main__":
    main()