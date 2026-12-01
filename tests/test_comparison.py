"""Saved-run aggregation checks; no benchmark pipelines are executed."""
import sys

import pytest

pd = pytest.importorskip("pandas")

from src.comparison import comparison_table, latest_submissions, load_runs
from scripts.analysis import strong_scaling_comparison as compare_runs


def measurements(tmp_path, parallel_times=(40, 50, 50, 60, 200), baseline_runs=5):
    rows = []
    for version, workers, times in (("sequential", 1, [100] * baseline_runs),
                                     ("dask", 4, parallel_times)):
        for repetition, seconds in enumerate(times, 1):
            rows.append(dict(version=version, workers=workers, n_reviews=1000,
                             repetition=repetition, elapsed_s=seconds, compute_s=seconds - 1,
                             config="timing=elapsed;warmup=synthetic" + (";batch=64" if workers > 1 else ""),
                             cache="warm", node="fortran", cpus=str(workers * 2)))
    path = tmp_path / "runs.csv"
    pd.DataFrame(rows).to_csv(path, index=False)
    return load_runs([path])


def test_median_and_sequential_speedup(tmp_path):
    table = comparison_table(measurements(tmp_path)).set_index("version")
    assert table.loc["dask", "median_s"] == 50
    assert table.loc["dask", "speedup"] == 2
    assert table.loc["dask", "runs"] == 5
    assert table.loc["sequential", "speedup"] == 1
    assert set(table["status"]) == {"ok"}


@pytest.mark.parametrize("baseline_runs,parallel_times,status", [
    (5, [50] * 4, "incomplete repetitions"),
    (1, [50] * 5, "incomplete sequential baseline"),
])
def test_incomplete_measurements_do_not_claim_speedup(tmp_path, baseline_runs, parallel_times, status):
    table = comparison_table(measurements(tmp_path, parallel_times, baseline_runs)).set_index("version")
    assert table.loc["dask", "status"] == status
    assert pd.isna(table.loc["dask", "speedup"])


def test_duplicates_are_rejected(tmp_path):
    runs = measurements(tmp_path)
    with pytest.raises(ValueError, match="Duplicate repetitions"):
        comparison_table(pd.concat([runs, runs.iloc[[0]]]))


@pytest.mark.parametrize("column,value", [("node", "julia"), ("cache", "cold"),
                                         ("n_reviews", 2000), ("config", "timing=old;warmup=none")])
def test_baseline_must_match_settings(tmp_path, column, value):
    runs = measurements(tmp_path)
    runs.loc[runs.version == "dask", column] = value
    table = comparison_table(runs).set_index("version")
    assert pd.isna(table.loc["dask", "speedup"])


def test_cli_reads_timing_files_and_saves_summary(tmp_path, monkeypatch):
    runs = measurements(tmp_path)
    directory = tmp_path / "timings" / "job123"
    directory.mkdir(parents=True)
    runs.to_csv(directory / "measurements.csv", index=False)
    monkeypatch.setattr(sys, "argv", ["strong_scaling_comparison.py", "--dir", str(tmp_path)])
    compare_runs.main()
    saved = pd.read_csv(tmp_path / "summaries" / "strong_scaling_table.csv")
    assert saved.set_index("version").loc["dask", "speedup"] == 2
    assert (tmp_path / "summaries" / "strong_scaling_plot.png").stat().st_size > 10000


def test_latest_submission_does_not_fill_missing_repetitions(tmp_path):
    runs = measurements(tmp_path)
    old_dir, new_dir = tmp_path / "job100", tmp_path / "job200"
    old_dir.mkdir()
    new_dir.mkdir()
    runs.assign(date="2026-11-30T12:00:00").to_csv(old_dir / "runs.csv", index=False)
    runs[runs.version == "dask"].iloc[:2].assign(date="2026-12-01T12:00:00").to_csv(new_dir / "runs.csv", index=False)
    selected = latest_submissions(load_runs([old_dir / "runs.csv", new_dir / "runs.csv"]))
    table = comparison_table(selected).set_index("version")
    assert table.loc["sequential", "runs"] == 5
    assert table.loc["dask", "runs"] == 2
    assert table.loc["dask", "status"] == "incomplete repetitions"
    assert str(new_dir) == table.loc["dask", "job_folders"]


def test_plot_keeps_different_input_sizes_separate(tmp_path):
    runs = measurements(tmp_path)
    larger = runs.copy()
    larger["n_reviews"] = 2000
    table = comparison_table(pd.concat([runs, larger]))
    paths = compare_runs.plot_comparison(table, tmp_path / "plot.png")
    assert len(paths) == 2
    assert all(path.stat().st_size > 10000 for path in paths)
