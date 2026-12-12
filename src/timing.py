"""Elapsed stage timers and optional separate stage profiles.

Parallel runners return, through profiled_batch, the review count and the
busy time of each batch; report() computes the pool's idle time from them.
Profiles of worker reading/scoring are diagnostics only. TimedIterator
separates serial reading from scoring.
"""

import csv
import os
import sys
import threading
import time
import cProfile
import pstats
from contextlib import contextmanager, nullcontext
from pathlib import Path

# Diagnostics of profiled runs. A value that a runner cannot measure is written as NA.
# Worker-seconds of different workers overlap: they are never the elapsed time of the run.
UNAVAILABLE = "NA"
TASK_COLUMNS = ["worker_pid", "thread_id", "start_epoch_s", "end_epoch_s", "n_reviews",
                "read_s", "score_s", "aggregate_s", "busy_s", "cpu_s"]
WORKER_COLUMNS = ["worker_pid", "thread_id", "batches", "n_reviews", "read_worker_s",
                  "score_worker_s", "aggregate_worker_s", "busy_worker_s", "cpu_worker_s",
                  "first_start_epoch_s", "last_end_epoch_s"]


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

    def finish(self, keep_worker_profiles=False):
        for name, profiler in self.profiles.items():
            profiler.dump_stats(str(self.directory / f"{name}.prof"))
        tasks = collect_worker_tasks(self.directory)
        if tasks:
            write_worker_tables(self.directory, tasks)
        for name in ("read", "score", "aggregate"):
            paths = sorted(self.directory.glob(f"worker-*-{name}.prof"))
            if paths:
                target = self.directory / f"{name}.prof"
                sources = ([target] if target.exists() else []) + paths
                combined = pstats.Stats(*(str(path) for path in sources))
                combined.dump_stats(str(target))
                if not keep_worker_profiles:
                    for path in paths:
                        path.unlink()
        for path in sorted(self.directory.glob("*.prof")):
            if path.name.startswith("worker-"):
                continue
            print(f"\nPROFILE {path.stem}: {path}")
            stats = pstats.Stats(str(path)).strip_dirs()
            for order in ("tottime", "cumulative"):
                stats.sort_stats(order).print_stats(15)
        print("Profiled run: no benchmark timing row was recorded.")


_WORKER_PROFILES = {}
_WORKER_TASK_LOGS = {}


def profile_stage(profiles, name):
    return profiles.stage(name) if profiles else nullcontext()


def _number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _record_task(profile_dir, start, end, count, busy_s, cpu_s):
    """WORKER, profiled runs only: append one task record to this worker's own file."""
    fd = _WORKER_TASK_LOGS.get(profile_dir)
    if fd is None:
        path = os.path.join(profile_dir, f"worker-{os.getpid()}-tasks.csv")
        fd = _WORKER_TASK_LOGS[profile_dir] = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    row = (os.getpid(), UNAVAILABLE, f"{start:.6f}", f"{end:.6f}", count,
           UNAVAILABLE, UNAVAILABLE, UNAVAILABLE, f"{busy_s:.6f}", f"{cpu_s:.6f}")
    os.write(fd, (",".join(str(value) for value in row) + "\n").encode("ascii"))


def collect_worker_tasks(directory):
    """DRIVER: read the task records of every worker and remove the per-worker pieces."""
    tasks = []
    for path in sorted(Path(directory).glob("worker-*-tasks.csv")):
        with path.open(newline="") as stream:
            tasks.extend(dict(zip(TASK_COLUMNS, row)) for row in csv.reader(stream) if row)
        path.unlink()
    return tasks


def write_worker_tables(directory, tasks=(), workers=None):
    """Write tasks.csv (one row per task) and workers.csv (one row per worker).

    tasks: dictionaries with the TASK_COLUMNS keys; a missing key is written as NA.
    workers: rows that are already summed per worker (threads have no tasks to list).
    A worker total is NA unless every one of its tasks has that value.
    """
    directory = Path(directory)
    tasks = sorted(tasks, key=lambda task: (_number(task.get("start_epoch_s")) or 0.0, str(task.get("worker_pid"))))
    if tasks:
        with (directory / "tasks.csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=TASK_COLUMNS, restval=UNAVAILABLE, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(tasks)
    if workers is None:
        groups = {}
        for task in tasks:
            key = (str(task.get("worker_pid", UNAVAILABLE)), str(task.get("thread_id", UNAVAILABLE)))
            groups.setdefault(key, []).append(task)
        workers = []
        for (pid, thread), items in sorted(groups.items()):
            def total(name, digits=6):
                values = [_number(item.get(name)) for item in items]
                return UNAVAILABLE if any(value is None for value in values) else round(sum(values), digits)
            starts = [_number(item.get("start_epoch_s")) for item in items]
            ends = [_number(item.get("end_epoch_s")) for item in items]
            reviews = total("n_reviews", 0)
            workers.append({
                "worker_pid": pid, "thread_id": thread, "batches": len(items),
                "n_reviews": reviews if reviews == UNAVAILABLE else int(reviews),
                "read_worker_s": total("read_s"), "score_worker_s": total("score_s"),
                "aggregate_worker_s": total("aggregate_s"), "busy_worker_s": total("busy_s"),
                "cpu_worker_s": total("cpu_s"),
                "first_start_epoch_s": UNAVAILABLE if None in starts else f"{min(starts):.6f}",
                "last_end_epoch_s": UNAVAILABLE if None in ends else f"{max(ends):.6f}",
            })
    if workers:
        with (directory / "workers.csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=WORKER_COLUMNS, restval=UNAVAILABLE, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(workers)


class ThreadProfiles:
    """Record callbacks that a library runs in its own threads (Polars map_elements).

    Before Python 3.12 cProfile sees only the thread that enabled it: a stage profiler enabled
    in the main thread records the main thread waiting, not the callbacks. Here every calling
    thread gets its own profiler, saved like the profile of a worker process and combined into
    the stage profile by Profiles.finish(). From Python 3.12 cProfile is process-wide and a
    second profiler cannot be enabled, so only the per-thread counts and times are kept.
    It is used only in profiled runs.
    """
    def __init__(self, directory, stage, python=True):
        self.directory, self.stage = Path(directory), stage
        self.python = python and sys.version_info < (3, 12)
        self.owner = threading.get_native_id()     # the stage profiler already covers this thread
        self.lock, self.states = threading.Lock(), {}
        self.epoch = time.time() - time.perf_counter()

    def _state(self):
        # Keyed by the operating-system thread: Polars' own threads get a new Python thread
        # state for every callback, so threading.local would forget them between calls.
        thread = threading.get_native_id()
        state = self.states.get(thread)
        if state is None:
            with self.lock:
                state = self.states.setdefault(thread, {
                    "thread": thread, "calls": 0, "busy": 0.0, "cpu": 0.0, "first": None, "last": None,
                    "profile": cProfile.Profile() if self.python and thread != self.owner else None})
        return state

    def wrap(self, function, count=False):
        """Return function(value) recorded per thread; count=True marks one review per call."""
        def call(value):
            state = self._state()
            profiler = state["profile"]
            t0, c0 = time.perf_counter(), time.thread_time()
            if state["first"] is None:
                state["first"] = t0
            if profiler is not None:
                profiler.enable()
            try:
                return function(value)
            finally:
                if profiler is not None:
                    profiler.disable()
                state["last"] = time.perf_counter()
                state["busy"] += state["last"] - t0
                state["cpu"] += time.thread_time() - c0
                state["calls"] += count
        return call

    def save(self):
        """Save the thread profiles and one workers.csv row per thread that ran callbacks."""
        rows = []
        for state in self.states.values():
            if state["profile"] is not None:
                state["profile"].dump_stats(str(self.directory / f"worker-t{state['thread']}-{self.stage}.prof"))
            rows.append({
                "worker_pid": os.getpid(), "thread_id": state["thread"], "n_reviews": state["calls"],
                f"{self.stage}_worker_s": round(state["busy"], 6), "busy_worker_s": round(state["busy"], 6),
                "cpu_worker_s": round(state["cpu"], 6),
                "first_start_epoch_s": f"{self.epoch + state['first']:.6f}",
                "last_end_epoch_s": f"{self.epoch + state['last']:.6f}",
            })
        write_worker_tables(self.directory, workers=rows)


def profiled_batch(work, records, profile_dir=None):
    """Stream and count worker records; profile reading/scoring only on request.

    Besides the count, it returns worker_busy_s: elapsed time inside this batch,
    including reading, scoring, aggregation and any waiting inside the task.
    add_times sums this internal measurement across batches so report() can
    compute idle worker-seconds without changing the elapsed stage columns.
    This measures task occupancy, not CPU execution time.
    """
    profiles = None
    if profile_dir is not None:
        if profile_dir not in _WORKER_PROFILES:
            from src.syscall_profile import worker_profiles
            _WORKER_PROFILES[profile_dir] = worker_profiles(profile_dir)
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

    if profiles:
        start, cpu_t0 = time.time(), time.thread_time()
    busy_t0 = time.perf_counter()
    with profiles.stage("score") if profiles else nullcontext():
        result = work(counted_records())
    busy_s = time.perf_counter() - busy_t0
    if profiles:
        # Written outside the worker stages: in syscall mode this one write counts as driver "compute".
        _record_task(profile_dir, start, time.time(), count, busy_s, time.thread_time() - cpu_t0)
        profiles.save_worker()
    return result, {"n_reviews": count, "worker_busy_s": busy_s}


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
