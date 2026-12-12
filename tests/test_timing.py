"""Check the shared timing code of src/timing.py.

The tests cover Timer, TimedIterator, profiled_batch, and add_times,
and confirm that the common template uses this same code. Short sleeps stand in
for reading and scoring where a known duration is needed; three reviews of the
team's worked example are used where a real batch is needed.
Run with: python -m pytest tests/test_timing.py -v
"""

import argparse
import csv
import multiprocessing
import time

import pytest

from src import run_common, timing
from src.aggregate import process_batch
from src.timing import Profiles, Timer, TimedIterator, add_times, profiled_batch

# These are three reviews of the worked example of tests/test_aggregate.py.
EXAMPLE = [("B1", "2018-07", 5, "The pizza was great and the staff were friendly."),
           ("B1", "2018-08", 4, "We ordered at 8pm."),
           ("B2", "2018-07", 1, "Very bad service, never again.")]


def slow_reviews(n, seconds):
    """Yield n items and take the given time to produce each, like a slow disk."""
    for i in range(n):
        time.sleep(seconds)
        yield i


def score_batch(reviews):
    """Score one batch in a worker process and return its table and review count."""
    # This must be a top-level function, so the pool can send it to the worker
    # processes of test_times_come_back_from_worker_processes.
    return profiled_batch(process_batch, reviews)


def test_timer_accumulates_per_stage():
    """A stage measured several times must add up, and stages must stay apart."""
    timer = Timer()
    with timer("score"):
        time.sleep(0.02)
    with timer("score"):
        time.sleep(0.02)
    with timer("read"):
        time.sleep(0.01)
    assert set(timer.seconds) == {"score", "read"}

    # The two blocks of 0.02 s are added together.
    assert timer.seconds["score"] >= 0.04
    assert 0.01 <= timer.seconds["read"] < timer.seconds["score"]


def test_timer_records_time_when_block_fails():
    """The time must be recorded when the block fails, so a crash keeps its times."""
    timer = Timer()
    with pytest.raises(ValueError):
        with timer("compute"):
            time.sleep(0.01)
            raise ValueError("the engine failed")
    assert timer.seconds["compute"] >= 0.01


def test_timed_iterator_counts_and_times():
    """The iterator must return the same items, count them, and time only reads."""
    reader = TimedIterator(slow_reviews(3, 0.01))
    items = []
    for item in reader:
        items.append(item)
        # This sleep stands in for the scoring; it must not count as reading.
        time.sleep(0.05)
    assert items == [0, 1, 2]
    assert reader.count == 3

    # The time covers the three reads of 0.01 s, without the three scorings of
    # 0.05 s.
    assert 0.03 <= reader.seconds < 0.15


def test_add_times_in_place():
    """add_times must add batch after batch into the same dictionary."""
    stats = {}
    same = add_times(stats, {"n_reviews": 100, "read_s": 0.5, "score_s": 40.0})
    add_times(stats, {"n_reviews": 50, "read_s": 0.25, "score_s": 20.0, "aggregate_s": 1.5})

    # The update is in place: the same dictionary comes back, not a copy. A
    # name that was not seen before (aggregate_s) is created.
    assert same is stats
    assert stats == {"n_reviews": 150, "read_s": 0.75, "score_s": 60.0, "aggregate_s": 1.5}

    # A count stays an integer, and an empty batch changes nothing.
    assert isinstance(stats["n_reviews"], int)
    assert add_times(stats, {}) == stats


def test_template_uses_this_timing_code():
    """The template must use the classes of src/timing.py: only one copy exists."""
    assert run_common.Timer is timing.Timer
    assert run_common.TimedIterator is timing.TimedIterator


def test_times_come_back_from_worker_processes():
    """With real processes, each worker must return the review count of its batch."""
    # The last worker gets no reviews.
    batches = [EXAMPLE[:2], EXAMPLE[2:], []]
    stats = {}

    # "spawn" starts the workers as new processes that share nothing with this
    # one, so everything they report really travels back through the return
    # value. The main process adds the counts of every batch.
    with multiprocessing.get_context("spawn").Pool(2) as pool:
        for partial, times in pool.map(score_batch, batches):
            add_times(stats, times)
    assert stats["n_reviews"] == 3
    # Each worker also reports how long it was busy with its batch (worker_busy_s),
    # so the main process can compute the idle time of the pool.
    assert stats["worker_busy_s"] >= 0
    assert "score_s" not in stats


def test_report_computes_idle_from_worker_busy_times(tmp_path):
    """idle = workers x compute - the busy time the workers reported."""
    args = argparse.Namespace(workers=4, results=str(tmp_path / "runs.csv"), repetition=1, cache="warm")
    timer = Timer()
    timer.seconds.update({"startup": 0.5, "compute": 100.0, "table": 2.0, "write": 1.0})
    stats = {"n_reviews": 1000, "worker_busy_s": 300.0, "merge_s": 20.0}
    run_common.report(args, "test", timer, stats, import_s=0.25, config="batch=1")
    with open(args.results, newline="") as f:
        row = next(csv.DictReader(f))

    # 4 workers x 100 s of compute = 400 worker-seconds available;
    # 300 were spent inside worker tasks, so 100 were idle.
    assert float(row["idle_s"]) == 100.0
    assert row["read_s"] == row["score_s"] == row["aggregate_s"] == "nan"
    assert "worker_busy_s" not in row  # internal measurement, same CSV schema

    # The elapsed time is compute + table + write. The startup (imports plus
    # creating the workers) is not included; it has its own column.
    assert float(row["elapsed_s"]) == 103.0
    assert float(row["startup_s"]) == 0.75
    assert float(row["merge_s"]) == 20.0


def test_reference_required_before_candidate_run(tmp_path):
    args = argparse.Namespace(reference=None, output=str(tmp_path / "out.csv"),
                              results=str(tmp_path / "runs.csv"))
    run_common.check_reference(args, "sequential")
    for version in ("processes", "dask", "polars"):
        with pytest.raises(ValueError, match="--reference is required"):
            run_common.check_reference(args, version)
    args.reference = str(tmp_path / "missing.csv")
    with pytest.raises(ValueError, match="not found"):
        run_common.check_reference(args, "polars")
    reference = tmp_path / "reference.csv"
    reference.write_text("reference")
    args.reference = str(reference)
    run_common.check_reference(args, "polars")
    for target in ("output", "results"):
        previous = getattr(args, target)
        setattr(args, target, str(reference))
        with pytest.raises(ValueError, match="overwrite"):
            run_common.check_reference(args, "polars")
        setattr(args, target, previous)


def test_parallel_batch_returns_count_and_busy_time():
    result, stats = profiled_batch(sum, iter([1, 2, 3]))
    assert result == 6
    assert stats["n_reviews"] == 3
    assert set(stats) == {"n_reviews", "worker_busy_s"} and stats["worker_busy_s"] >= 0


def test_separate_profiles_pause_parent_and_combine_worker_parts(tmp_path, capsys):
    import pstats

    def read_marker():
        return 1

    def table_marker():
        return 2

    folder = tmp_path / "profiles"
    profiles = Profiles(folder)
    timer = Timer(profiles)
    with timer("compute"):
        with profiles.stage("read"):
            read_marker()
    with timer("table"):
        table_marker()
    # Two worker batches accumulate into the same read/score profiles.
    for _ in range(2):
        result, stats = profiled_batch(sum, iter([1, 2, 3]), str(folder))
        assert result == 6 and stats["n_reviews"] == 3
    profiles.finish()
    assert {p.name for p in folder.glob("*.prof")} == {"compute.prof", "table.prof", "read.prof", "score.prof"}
    compute = pstats.Stats(str(folder / "compute.prof")).stats
    table = pstats.Stats(str(folder / "table.prof")).stats
    assert not any(key[2] == "read_marker" for key in compute)
    assert any(key[2] == "table_marker" for key in table)
    assert "no benchmark timing row" in capsys.readouterr().out


def test_runner_supplied_idle_wins(tmp_path):
    """A runner that sets idle_s itself (Polars: NaN) is not overridden."""
    args = argparse.Namespace(workers=4, results=str(tmp_path / "runs.csv"), repetition=1, cache="warm")
    timer = Timer()
    timer.seconds.update({"startup": 0.5, "compute": 10, "table": 2, "write": 1})
    stats = {"n_reviews": 20, "read_s": 1.0, "score_s": 8.0, "aggregate_s": 1.0,
             "worker_busy_s": 30.0, "idle_s": float("nan")}
    run_common.report(args, "polars", timer, stats, 0.1)
    with open(args.results, newline="") as stream:
        row = next(csv.DictReader(stream))
    assert row["idle_s"] == "nan"
    assert float(row["score_s"]) == 8.0


@pytest.mark.parametrize("workers", [1, 4])
def test_report_does_not_infer_idle_from_elapsed_stages(tmp_path, workers):
    args = argparse.Namespace(workers=workers, results=str(tmp_path / "runs.csv"), repetition=1, cache="warm")
    timer = Timer()
    timer.seconds.update({"compute": 10, "table": 2, "write": 1})
    stats = {"n_reviews": 20, "read_s": 1.0, "score_s": 8.0, "aggregate_s": 1.0}
    run_common.report(args, "sequential" if workers == 1 else "dask", timer, stats, 0.1)
    with open(args.results, newline="") as stream:
        row = next(csv.DictReader(stream))
    assert row["idle_s"] == "nan"
    assert float(row["score_s"]) == 8.0
    assert float(row["elapsed_s"]) == 13.0


@pytest.mark.parametrize("busy, expected", [(0.0, 40.0), (float("nan"), None),
                                            (float("inf"), None), (-1.0, None)])
def test_report_handles_zero_and_invalid_worker_busy_times(tmp_path, busy, expected):
    args = argparse.Namespace(workers=4, results=str(tmp_path / "runs.csv"), repetition=1, cache="warm")
    timer = Timer()
    timer.seconds.update({"compute": 10, "table": 2, "write": 1})
    run_common.report(args, "processes", timer, {"n_reviews": 0, "worker_busy_s": busy}, 0.1)
    with open(args.results, newline="") as stream:
        row = next(csv.DictReader(stream))
    assert row["idle_s"] == "nan" if expected is None else float(row["idle_s"]) == expected


def test_unmeasured_parallel_breakdown_stays_nan(tmp_path):
    args = argparse.Namespace(workers=4, results=str(tmp_path / "runs.csv"), repetition=1, cache="warm")
    timer = Timer()
    timer.seconds.update({"startup": 0.5, "compute": 10, "table": 2, "write": 1})
    run_common.report(args, "processes", timer, {"n_reviews": 20, "merge_s": 0.5}, 0.1)
    with open(args.results, newline="") as stream:
        row = next(csv.DictReader(stream))
    assert row["read_s"] == row["score_s"] == row["aggregate_s"] == row["idle_s"] == "nan"
    assert float(row["elapsed_s"]) == 13


def test_worker_tables_keep_tasks_separate_from_elapsed_time(tmp_path):
    from src.timing import UNAVAILABLE, write_worker_tables
    tasks = [
        {"worker_pid": 7, "start_epoch_s": "10.0", "end_epoch_s": "12.0", "n_reviews": 5, "busy_s": 2.0, "cpu_s": 1.5},
        {"worker_pid": 7, "start_epoch_s": "12.0", "end_epoch_s": "13.0", "n_reviews": 3, "busy_s": 1.0, "cpu_s": 0.5},
        {"worker_pid": 8, "start_epoch_s": "10.5", "end_epoch_s": "11.0", "n_reviews": 2, "busy_s": 0.5},
    ]
    write_worker_tables(tmp_path, tasks)
    import csv
    workers = {row["worker_pid"]: row for row in csv.DictReader((tmp_path / "workers.csv").open())}
    assert workers["7"]["batches"] == "2" and workers["7"]["n_reviews"] == "8"
    assert float(workers["7"]["busy_worker_s"]) == 3.0 and float(workers["7"]["cpu_worker_s"]) == 2.0
    # A worker without CPU time for every task gets NA, never a partial sum.
    assert workers["8"]["cpu_worker_s"] == UNAVAILABLE and workers["8"]["read_worker_s"] == UNAVAILABLE
    assert workers["7"]["first_start_epoch_s"] == "10.000000" and workers["7"]["last_end_epoch_s"] == "13.000000"
    assert len(list(csv.DictReader((tmp_path / "tasks.csv").open()))) == 3


def test_profiled_batches_record_every_task(tmp_path):
    import csv
    folder = tmp_path / "profiles"
    profiles = Profiles(folder)
    for _ in range(3):
        profiled_batch(sum, iter([1, 2]), str(folder))
    profiles.finish(keep_worker_profiles=True)
    rows = list(csv.DictReader((folder / "tasks.csv").open()))
    assert len(rows) == 3 and sum(int(row["n_reviews"]) for row in rows) == 6
    assert not list(folder.glob("worker-*-tasks.csv"))
    assert list(folder.glob("worker-*-score.prof"))


def test_thread_profiles_count_calls_per_thread(tmp_path):
    import csv
    import threading
    from src.timing import ThreadProfiles
    threads = ThreadProfiles(tmp_path, "score")
    work = threads.wrap(lambda value: value * 2, count=True)
    other = threading.Thread(target=lambda: [work(i) for i in range(4)])
    other.start()
    other.join()
    assert [work(i) for i in range(3)] == [0, 2, 4]
    threads.save()
    rows = list(csv.DictReader((tmp_path / "workers.csv").open()))
    assert sorted(int(row["n_reviews"]) for row in rows) == [3, 4]
