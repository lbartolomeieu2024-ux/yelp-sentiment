"""Sequential baseline: read -> score -> aggregate the reviews on one core.

Modes (for the profiling):
    full   read + score + aggregate, write the table (the baseline every speedup is compared to)
    read   only read and parse the reviews
    score  load the texts into memory first (not timed), then time only VADER
"""
import argparse
import csv
import os
import platform
import sys
import time
from datetime import datetime
from itertools import islice

_t_start = time.perf_counter()   # clock starts before the heavy imports, to measure startup

# add the repo folder to Python's import path, so "from src..." works
# when we run "python scripts/run_sequential.py" (Python only looks in scripts/ by default)
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from src.reader import read_reviews                  # noqa: E402  yields (business_id, month, stars, text)
from src.aggregate import process_batch, to_table    # noqa: E402  A: VADER scoring + counters per (business, month)
from src.sentiment import score                      # noqa: E402  VADER: loads its word list when imported
from src.io_utils import append_result_row           # noqa: E402  B: adds one row to a results CSV, safely

STARTUP_S = time.perf_counter() - _t_start           # imports + VADER word list: paid once by every process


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


def node_load():
    """Load of the node over the last minute: if it is above the number of CPUs, others are using the cores."""
    try:
        return round(os.getloadavg()[0], 2)
    except OSError:
        return ""


def run_full(path, n_reviews, output):
    """The baseline: read + score + aggregate + write the table."""
    reader = TimedReader(records(path, n_reviews))
    t0 = time.perf_counter()
    agg = process_batch(reader)                # read + VADER + counters, one review at a time
    t1 = time.perf_counter()
    rows = to_table(agg)                       # shares and means per (business, month), sorted
    t2 = time.perf_counter()
    write_table(rows, output)
    t3 = time.perf_counter()
    return {"n_reviews": reader.count, "n_keys": len(rows),
            "read_s": reader.seconds,
            "score_s": (t1 - t0) - reader.seconds,   # everything in process_batch that is not reading
            "aggregate_s": t2 - t1, "write_s": t3 - t2}


def run_read_only(path, n_reviews):
    """Only read and parse: how much time is file reading + JSON?"""
    t0 = time.perf_counter()
    n = sum(1 for _ in records(path, n_reviews))
    return {"n_reviews": n, "read_s": time.perf_counter() - t0}


def run_score_only(path, n_reviews):
    """Only VADER: texts are loaded into memory first (not timed). Use on samples, not the full 5 GB file."""
    texts = [review[3] for review in records(path, n_reviews)]
    t0 = time.perf_counter()
    for text in texts:
        score(text)
    return {"n_reviews": len(texts), "score_s": time.perf_counter() - t0}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", required=True, help="JSON-lines review file")
    p.add_argument("--n-reviews", type=int, default=None, help="use only the first N reviews (default: all)")
    p.add_argument("--workers", type=int, default=1, help="always 1 for the sequential version")
    p.add_argument("--output", default="results/tables/sequential.csv", help="where to write the output table")
    p.add_argument("--results", default="results/sequential.csv", help="CSV that gets one row per run")
    p.add_argument("--repetition", type=int, default=1, help="repetition number (1-5), written to the results CSV")
    p.add_argument("--mode", choices=["full", "read", "score"], default="full")
    args = p.parse_args()

    if args.workers != 1:
        p.error("the sequential baseline always uses 1 worker")

    path = os.path.expanduser(args.input)      # turns "~/..." into "/home/pc84/..." (needed inside job scripts)
    load = node_load()

    t0 = time.perf_counter()
    if args.mode == "full":
        m = run_full(path, args.n_reviews, os.path.expanduser(args.output))
    elif args.mode == "read":
        m = run_read_only(path, args.n_reviews)
    else:
        m = run_score_only(path, args.n_reviews)
    elapsed = time.perf_counter() - t0         # startup is NOT included: it is reported separately

    read_s, score_s = m.get("read_s", 0.0), m.get("score_s", 0.0)
    aggregate_s, write_s = m.get("aggregate_s", 0.0), m.get("write_s", 0.0)
    print(f"mode={args.mode} | {m['n_reviews']} reviews | startup {STARTUP_S:.2f}s | read {read_s:.3f}s "
          f"| score {score_s:.3f}s | aggregate {aggregate_s:.3f}s | write {write_s:.3f}s "
          f"| total {elapsed:.3f}s | node load {load}")
    if args.mode == "full":
        print(f"{m['n_keys']} (business, month) rows | shares: read {100 * read_s / elapsed:.1f}% "
              f"| score {100 * score_s / elapsed:.1f}% | aggregate+write {100 * (aggregate_s + write_s) / elapsed:.1f}%")
    if score_s > 0:
        print(f"VADER speed: {m['n_reviews'] / score_s:.0f} reviews/s")

    version = "sequential" if args.mode == "full" else f"sequential_{args.mode}_only"
    append_result_row(args.results, {
        "version": version, "workers": 1, "n_reviews": m["n_reviews"],
        "repetition": args.repetition, "elapsed_s": round(elapsed, 3),
        "read_s": round(read_s, 3), "score_s": round(score_s, 3), "aggregate_s": round(aggregate_s, 4),
        "node": platform.node(), "slurm_job_id": os.environ.get("SLURM_JOB_ID", ""),
        "node_load": load, "date": datetime.now().isoformat(timespec="seconds"),
    })


if __name__ == "__main__":
    main()