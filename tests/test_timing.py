"""Check the shared timing code of src/timing.py.

The tests cover Timer, TimedIterator, timed_batch, add_times, and idle_seconds,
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
from src.timing import Profiles, Timer, TimedIterator, add_times, idle_seconds, profiled_batch, timed_batch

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
    """Score one batch in a worker process and return its table and its times."""
    # This must be a top-level function, so the pool can send it to the worker
    # processes of test_times_come_back_from_worker_processes.
    return timed_batch(process_batch, reviews)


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


def test_timed_batch_splits_read_and_score():
    """timed_batch must split the time of a batch into reading and scoring."""
    def work(reviews):
        """Spend 0.01 s of "scoring" on each review and return their sum."""
        total = 0
        for review in reviews:
            time.sleep(0.01)
            total += review
        return total

    # The result of work comes back unchanged, and the times use the names of
    # the results CSV.
    result, times = timed_batch(work, slow_reviews(5, 0.02))
    assert result == 0 + 1 + 2 + 3 + 4
    assert set(times) == {"n_reviews", "read_s", "score_s"}
    assert times["n_reviews"] == 5

    # There were five reads of 0.02 s and five scorings of 0.01 s.
    assert times["read_s"] >= 5 * 0.02
    assert times["score_s"] >= 5 * 0.01
    assert times["read_s"] > times["score_s"]


def test_timed_batch_same_table_as_process_batch():
    """Timing a batch must not change its result: the table of process_batch."""
    partial, times = timed_batch(process_batch, EXAMPLE)
    assert partial == process_batch(EXAMPLE)
    assert times["n_reviews"] == 3
    assert times["read_s"] >= 0 and times["score_s"] > 0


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


def test_idle_seconds():
    """Idle time must be workers x compute minus the work done by the workers."""
    # One worker that is busy all the time leaves nothing idle. Four workers
    # with 400 s available that worked 300 s leave 100 s idle.
    assert idle_seconds(1, 100.0, 100.0) == 0.0
    assert idle_seconds(4, 100.0, 300.0) == 100.0

    # Check the formula with the pilot of the process pool on the cluster
    # (results/pilot, 14 Nov, job 29846): 16 workers, a collect phase of
    # 342.806 s, and 55.801 s of reading plus 4565.358 s of scoring over all
    # the workers. The 16 workers did not work for 864 s, 15.7 % of their time.
    idle = idle_seconds(16, 342.806, 55.801 + 4565.358)
    assert idle == pytest.approx(863.737)
    assert idle / (16 * 342.806) == pytest.approx(0.157, abs=0.001)


def test_template_uses_this_timing_code():
    """The template must use the classes of src/timing.py: only one copy exists."""
    assert run_common.Timer is timing.Timer
    assert run_common.TimedIterator is timing.TimedIterator


def test_times_come_back_from_worker_processes():
    """With real processes, each worker must return the times of its batch."""
    # The last worker gets no reviews.
    batches = [EXAMPLE[:2], EXAMPLE[2:], []]
    stats = {}

    # "spawn" starts the workers as new processes that share nothing with this
    # one, so everything they report really travels back through the return
    # value. The main process adds the times of every batch.
    with multiprocessing.get_context("spawn").Pool(2) as pool:
        for partial, times in pool.map(score_batch, batches):
            add_times(stats, times)
    assert stats["n_reviews"] == 3
    assert stats["read_s"] >= 0 and stats["score_s"] > 0


def test_report_does_not_infer_idle_from_elapsed_stages(tmp_path):
    """Elapsed stages must not be multiplied by workers to infer idle time."""
    args = argparse.Namespace(workers=4, results=str(tmp_path / "runs.csv"), repetition=1, cache="warm")
    timer = Timer()
    timer.seconds.update({"startup": 0.5, "compute": 100.0, "table": 2.0, "write": 1.0})
    stats = {"n_reviews": 1000, "read_s": 10.0, "score_s": 280.0, "aggregate_s": 10.0, "merge_s": 20.0}
    run_common.report(args, "test", timer, stats, import_s=0.25, config="batch=1")
    with open(args.results, newline="") as f:
        row = next(csv.DictReader(f))

    assert row["idle_s"] == "nan"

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


def test_parallel_batch_returns_counts_not_summed_durations():
    result, stats = profiled_batch(sum, iter([1, 2, 3]))
    assert result == 6
    assert stats == {"n_reviews": 3}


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
        assert result == 6 and stats == {"n_reviews": 3}
    profiles.finish()
    assert {p.name for p in folder.glob("*.prof")} == {"compute.prof", "table.prof", "read.prof", "score.prof"}
    compute = pstats.Stats(str(folder / "compute.prof")).stats
    table = pstats.Stats(str(folder / "table.prof")).stats
    assert not any(key[2] == "read_marker" for key in compute)
    assert any(key[2] == "table_marker" for key in table)
    assert "no benchmark timing row" in capsys.readouterr().out


def test_unmeasured_parallel_breakdown_stays_nan(tmp_path):
    args = argparse.Namespace(workers=4, results=str(tmp_path / "runs.csv"), repetition=1, cache="warm")
    timer = Timer()
    timer.seconds.update({"startup": 0.5, "compute": 10, "table": 2, "write": 1})
    run_common.report(args, "processes", timer, {"n_reviews": 20, "merge_s": 0.5}, 0.1)
    with open(args.results, newline="") as stream:
        row = next(csv.DictReader(stream))
    assert row["read_s"] == row["score_s"] == row["aggregate_s"] == row["idle_s"] == "nan"
    assert float(row["elapsed_s"]) == 13
