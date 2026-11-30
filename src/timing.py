"""Elapsed stage timers and optional separate Python profiles.

Current parallel runners return counts through profiled_batch, not summed
worker durations. Profiles of worker reading/scoring are diagnostics only.
TimedIterator separates serial reading from scoring. The older timed_batch
and idle_seconds helpers remain available for historical worker-time checks.
"""

import time
import cProfile
import pstats
from contextlib import contextmanager, nullcontext
from pathlib import Path


class Profiles:
    """Optional separate Python profiles; nested stages pause their parent.

    The compute profile covers driver orchestration. Reading/scoring profiles
    from worker processes are combined separately, never treated as elapsed
    benchmark timings. Warm-up and validation are not profiled.
    """
    def __init__(self, directory, worker=False):
        self.directory = Path(directory)
        if not worker:
            self.directory.mkdir(parents=True, exist_ok=False)
        self.worker = worker
        self.profiles = {}
        self.active = None

    @contextmanager
    def stage(self, name):
        previous = self.active
        if previous is not None:
            previous.disable()
        if name not in self.profiles:
            self.profiles[name] = cProfile.Profile()
        profiler = self.profiles[name]
        self.active = profiler
        profiler.enable()
        try:
            yield
        finally:
            profiler.disable()
            self.active = previous
            if previous is not None:
                previous.enable()

    def save_worker(self):
        import os
        for name, profiler in self.profiles.items():
            profiler.dump_stats(str(self.directory / f"worker-{os.getpid()}-{name}.prof"))

    def finish(self):
        for name, profiler in self.profiles.items():
            profiler.dump_stats(str(self.directory / f"{name}.prof"))
        for name in ("read", "score"):
            paths = sorted(self.directory.glob(f"worker-*-{name}.prof"))
            if paths:
                target = self.directory / f"{name}.prof"
                sources = ([target] if target.exists() else []) + paths
                combined = pstats.Stats(*(str(path) for path in sources))
                combined.dump_stats(str(target))
                for path in paths:
                    path.unlink()
        for path in sorted(self.directory.glob("*.prof")):
            print(f"\nPROFILE {path.stem}: {path}")
            stats = pstats.Stats(str(path)).strip_dirs()
            for order in ("tottime", "cumulative"):
                stats.sort_stats(order).print_stats(15)
        print("Profiled run: no benchmark timing row was recorded.")


_WORKER_PROFILES = {}


def profile_stage(profiles, name):
    return profiles.stage(name) if profiles else nullcontext()


def profiled_batch(work, records, profile_dir=None):
    """Stream and count worker records; profile reading/scoring only on request."""
    profiles = None
    if profile_dir is not None:
        if profile_dir not in _WORKER_PROFILES:
            _WORKER_PROFILES[profile_dir] = Profiles(profile_dir, worker=True)
        profiles = _WORKER_PROFILES[profile_dir]
    count = 0

    def counted_records():
        nonlocal count
        if profiles is None:
            for record in records:
                count += 1
                yield record
            return
        iterator = iter(records)
        while True:
            with profiles.stage("read") if profiles else nullcontext():
                try:
                    record = next(iterator)
                except StopIteration:
                    return
            count += 1
            yield record

    with profiles.stage("score") if profiles else nullcontext():
        result = work(counted_records())
    if profiles:
        profiles.save_worker()
    return result, {"n_reviews": count}


class Timer:
    """Add up the elapsed (wall-clock) time of each stage of the main process."""

    # The stages are startup, compute, table, and write. To measure one, create
    # timer = Timer() and run the code inside a with timer("compute") block.
    # timer.seconds["compute"] then holds the seconds spent inside the block.
    def __init__(self, profiles=None):
        """Start with no measured stages."""
        # Keep the accumulated seconds per stage, for example
        # {"compute": 250.1, "table": 9.1}.
        self.seconds = {}
        self.profiles = profiles

    @contextmanager
    def __call__(self, name):
        """Time the code inside a with block and add it to the named stage."""
        # perf_counter is the most precise clock for measuring an interval.
        t0 = time.perf_counter()
        try:
            # The code inside the with block runs here.
            with self.profiles.stage(name) if self.profiles else nullcontext():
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
    def __init__(self, iterable, profiles=None):
        """Start from any iterable of reviews, with nothing read yet."""
        self._it = iter(iterable)
        self.profiles = profiles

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
            if self.profiles:
                with self.profiles.stage("read"):
                    item = next(self._it)
            else:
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
