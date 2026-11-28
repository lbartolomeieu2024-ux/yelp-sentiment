"""Measure the stages of the pipeline with the same code in every version.

The sequential, process-pool, Dask, and Polars versions all time the same
stages with this module, so the times in the results CSV can be compared.
Timer and TimedIterator are the classes of the common template:
src/run_common.py imports them from here, so there is only one copy of them.

Timing the work of the workers
------------------------------
Each process has its own memory, so the main process cannot read the clock of
a worker. Every worker therefore calls timed_batch for its own batch and
returns the times together with its partial table. The main process adds them
up with add_times, and idle_seconds gives the time the workers could have
worked but did not.
"""

import time
from contextlib import contextmanager


class Timer:
    """Add up the elapsed (wall-clock) time of each stage of the main process."""

    # The stages are startup, compute, table, and write. To measure one, create
    # timer = Timer() and run the code inside a with timer("compute") block.
    # timer.seconds["compute"] then holds the seconds spent inside the block.
    def __init__(self):
        """Start with no measured stages."""
        # Keep the accumulated seconds per stage, for example
        # {"compute": 250.1, "table": 9.1}.
        self.seconds = {}

    @contextmanager
    def __call__(self, name):
        """Time the code inside a with block and add it to the named stage."""
        # perf_counter is the most precise clock for measuring an interval.
        t0 = time.perf_counter()
        try:
            # The code inside the with block runs here.
            yield
        finally:
            # This runs even if the block raises an error, so the time is
            # always recorded. Adding to the previous value makes a stage that
            # is measured many times accumulate.
            self.seconds[name] = self.seconds.get(name, 0.0) + time.perf_counter() - t0


class TimedIterator:
    """Wrap the reviews of a reader and add up the time spent producing them."""

    # The reviews come from src/reader.py or src/io_utils.py. process_batch
    # (src/aggregate.py) asks for one review, scores it, and asks for the next
    # one, so reading and scoring are mixed in the same loop. Timing every
    # request for the next review separates the reading from the scoring.
    # The cost is two clock reads per review (about 0.1 microseconds), which is
    # tiny next to VADER (about 400 microseconds per review).
    def __init__(self, iterable):
        """Start from any iterable of reviews, with nothing read yet."""
        self._it = iter(iterable)

        # Count the reviews that were read and the total time spent reading.
        self.count = 0
        self.seconds = 0.0

    def __iter__(self):
        """Return the iterator itself, so a for loop can consume it."""
        return self

    def __next__(self):
        """Return the next review and add the time spent producing it."""
        t0 = time.perf_counter()
        try:
            # This is the reading: one line of the file plus its JSON parsing.
            item = next(self._it)
        finally:
            # This also runs when the reviews run out, so the last read is
            # counted too.
            self.seconds += time.perf_counter() - t0
        self.count += 1
        return item


def timed_batch(work, records):
    """Run work(records) and split its time into reading and scoring."""
    # work is the function that consumes the reviews; in this project it is
    # process_batch from src/aggregate.py. A worker calls timed_batch with
    # process_batch and the reviews of its own batch, which come from
    # read_reviews_range(path, start, end) in src/io_utils.py.
    reader = TimedIterator(records)
    t0 = time.perf_counter()

    # Read, score, and update the counters, one review at a time. busy is the
    # whole time of this batch.
    result = work(reader)
    busy = time.perf_counter() - t0

    # Use the same names as the columns of the results CSV (src/io_utils.py).
    # Everything in work that is not reading counts as scoring.
    times = {"n_reviews": reader.count,
             "read_s": reader.seconds,
             "score_s": busy - reader.seconds}
    return result, times


def add_times(total, times):
    """Add the times of one batch to the total of the run, in place."""
    # The main process starts with stats = {} and calls add_times(stats, times)
    # for every batch that comes back. The total is updated in place, like the
    # table in merge_into (src/aggregate.py).
    for name, value in times.items():
        # A name seen for the first time starts at 0.
        total[name] = total.get(name, 0) + value

    # Return the same dictionary, now updated.
    return total


def idle_seconds(workers, compute_s, busy_s):
    """Return the time the workers could have worked but did not (idle_s)."""
    # The workers are available during the whole compute stage, so together
    # they have workers * compute_s seconds. busy_s is what they really worked:
    # read_s + score_s + aggregate_s, added over all the workers. What is left
    # is lost time: creating the workers, waiting for the main process (for
    # example while it merges), and waiting for the slowest worker to finish.
    return workers * compute_s - busy_s
