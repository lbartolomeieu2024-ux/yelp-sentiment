"""Saved-run aggregation checks; no benchmark pipelines are executed."""
import sys

import pytest

pd = pytest.importorskip("pandas")

from src.comparison import comparison_table, load_runs
from scripts.analysis import compare_runs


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
    monkeypatch.setattr(sys, "argv", ["compare_runs.py", "--dir", str(tmp_path)])
    compare_runs.main()
    saved = pd.read_csv(tmp_path / "summaries" / "comparison.csv")
    assert saved.set_index("version").loc["dask", "speedup"] == 2
