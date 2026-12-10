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


def test_combined_comparison_excludes_archived_and_supporting_copies(tmp_path):
    pytest.importorskip("matplotlib")
    from scripts.analysis import strong_scaling_all as combined

    runs = measurements(tmp_path)
    runs = runs[runs.version == "dask"].assign(n_reviews=combined.FULL, slurm_job_id=100)
    active = tmp_path / "dask" / "timings" / "job100"
    active.mkdir(parents=True)
    runs.to_csv(active / "runs.csv", index=False)
    for location in ("dask/old", "dask/extra/handover", "dask/reports", "dask/sample",
                     "weak/n6990280", "dask/profiles/python", "processes/daytime_runs",
                     "polars_processes/profile"):
        archived = tmp_path / location / "timings" / "job999"
        archived.mkdir(parents=True)
        runs.assign(elapsed_s=999, slurm_job_id=999).to_csv(archived / "runs.csv", index=False)

    selected = combined.latest_job(combined.load(str(tmp_path), []))
    assert len(selected) == 5
    assert set(selected["jobkey"]) == {100}
    assert selected["elapsed_s"].tolist() == runs["elapsed_s"].tolist()


def test_combined_comparison_reads_multirow_dask_and_single_row_polars_files(tmp_path):
    pytest.importorskip("matplotlib")
    from scripts.analysis import strong_scaling_all as combined

    runs = measurements(tmp_path).assign(n_reviews=combined.FULL, slurm_job_id=100)
    dask = tmp_path / "dask" / "timings" / "job100"
    polars = tmp_path / "polars" / "timings" / "job200"
    dask.mkdir(parents=True)
    polars.mkdir(parents=True)
    candidates = runs[runs.version == "dask"]
    candidates.to_csv(dask / "runs.csv", index=False)
    for rep in range(1, 6):
        candidates[candidates.repetition == rep].assign(version="polars", slurm_job_id=200).to_csv(
            polars / f"polars_w4_rep{rep}.csv", index=False)

    loaded = combined.load(str(tmp_path), [])
    assert loaded.groupby("version").size().to_dict() == {"dask": 5, "polars": 5}
    assert loaded.groupby("version")["elapsed_s"].median().to_dict() == {"dask": 50, "polars": 50}


@pytest.mark.parametrize("new_repetitions", [2, 5])
def test_combined_keeps_both_polars_versions_and_newest_baseline(tmp_path, new_repetitions):
    pytest.importorskip("matplotlib")
    from scripts.analysis import strong_scaling_all as combined

    runs = measurements(tmp_path).assign(n_reviews=combined.FULL, slurm_job_id=100)
    sequential = runs[runs.version == "sequential"].copy()
    candidate = runs[runs.version == "dask"].copy()
    submissions = [
        ("polars", 100, candidate.assign(version="polars", elapsed_s=50)),
        ("polars_processes", 200, candidate.assign(version="polars_processes", elapsed_s=25)),
        ("polars_processes", 300, candidate.iloc[:new_repetitions].assign(version="polars_processes", elapsed_s=20)),
        ("processes", 100, sequential),
        ("polars_processes", 300, sequential.assign(elapsed_s=95)),
    ]
    for approach, job, frame in submissions:
        folder = tmp_path / approach / "timings" / f"job{job}"
        folder.mkdir(parents=True, exist_ok=True)
        for row in frame.assign(slurm_job_id=job).to_dict("records"):
            name = f"{row['version']}_w{row['workers']}_rep{row['repetition']}.csv"
            pd.DataFrame([row]).to_csv(folder / name, index=False)

    selected = combined.latest_job(combined.load(str(tmp_path), []))
    baseline, _, table, overheads = combined.summarise(selected, reps=5)
    table = table.set_index("version")
    assert baseline == 95
    assert set(table.index) == {"polars", "polars_processes"}
    assert set(table.baseline_job) == {300}
    assert table.loc["polars", "speedup"] == 1.9
    assert table.loc["polars_processes", "speedup"] == 4.75
    assert table.loc["polars_processes", "runs"] == new_repetitions
    assert bool(table.loc["polars_processes", "complete"]) == (new_repetitions == 5)
    assert set(overheads.version) == {"sequential", "polars", "polars_processes"}
