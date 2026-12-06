"""Check the efficiency table and the plot made by scripts/analysis/weak_scaling_comparison.py.

No job is run here. Each test writes a few rows with known times, exactly as
the shared job writes its results, and checks the numbers that the script
derives from them: the medians, the baselines, the efficiency, and the notes
for the report.
Run with: python -m pytest tests/test_weak_scaling.py -v
"""

import glob
import os
import sys

import pytest

# The table is built with pandas, which is in the course environment. These
# tests are skipped when it is not installed.
pd = pytest.importorskip("pandas")

from scripts.analysis import weak_scaling_comparison as weak_scaling
from scripts.analysis.weak_scaling_comparison import labels, load_runs, problems, weak_table
from src.io_utils import append_result_row

# These tests use 200 reviews per worker (200,000 in the real experiment).
N = 200


def write_runs(folder, version, workers, n_reviews, times, **more):
    """Write one run per time into the folder of its problem size."""
    # The rows are written with append_result_row (src/io_utils.py), exactly as
    # the shared job does: <folder>/n<reviews>/runs.csv.
    out = os.path.join(str(folder), f"n{n_reviews}")
    os.makedirs(out, exist_ok=True)
    for repetition, elapsed in enumerate(times, start=1):
        row = {"version": version, "workers": workers, "n_reviews": n_reviews, "repetition": repetition,
               "elapsed_s": elapsed, "node": "fortran"}
        row.update(more)
        append_result_row(os.path.join(out, "runs.csv"), row)


def table_of(folder, **options):
    """Build the weak-scaling table of a folder, indexed by version and size."""
    runs = load_runs(sorted(glob.glob(os.path.join(str(folder), "*", "runs.csv"))))
    table, skipped = weak_table(runs, N, **options)
    return table.set_index(["version", "workers", "n_reviews"]), skipped


def test_efficiency_from_medians(tmp_path):
    """Efficiency must be T(1, N) / T(p, p x N), using the median of the runs."""
    # The runs with 2 workers have a median of 100. With 4 workers, one slow
    # run does not move the median.
    write_runs(tmp_path, "processes", 1, 1 * N, [80, 80, 80, 80, 80])
    write_runs(tmp_path, "processes", 2, 2 * N, [100, 90, 110, 100, 100])
    write_runs(tmp_path, "processes", 4, 4 * N, [160, 160, 160, 160, 400])
    table, skipped = table_of(tmp_path)
    assert skipped == 0
    assert table.loc[("processes", 1, 1 * N), "efficiency"] == 1.0
    two = table.loc[("processes", 2, 2 * N)]
    assert (two["runs"], two["median_s"], two["min_s"], two["max_s"]) == (5, 100, 90, 110)
    assert two["efficiency"] == pytest.approx(80 / 100)

    # The spread uses the slowest run (low) and the fastest run (high).
    assert two["efficiency_lo"] == pytest.approx(80 / 110)
    assert two["efficiency_hi"] == pytest.approx(80 / 90)
    assert two["baseline"] == "same version, 1 worker" and two["t1_s"] == 80

    # With 4 workers the time is the median 160, not the mean 208.
    assert table.loc[("processes", 4, 4 * N), "efficiency"] == pytest.approx(80 / 160)


def test_only_weak_scaling_runs_are_used(tmp_path):
    """Only runs with p workers on p x N reviews must count; others are left out."""
    write_runs(tmp_path, "processes", 1, 1 * N, [80] * 5)
    write_runs(tmp_path, "processes", 2, 2 * N, [100] * 5)

    # These rows are not part of the experiment: 4 workers on the problem of 2
    # (strong scaling), a problem that is not a multiple of N, and a conversion
    # row, which is not a run. The two groups of five runs are counted as
    # skipped (10); the conversion row is dropped before counting.
    write_runs(tmp_path, "processes", 4, 2 * N, [60] * 5)
    write_runs(tmp_path, "processes", 2, 2 * N + 50, [100] * 5)
    write_runs(tmp_path, "to_parquet", 1, 2 * N, [5])
    table, skipped = table_of(tmp_path)
    assert skipped == 10
    assert sorted(table.index) == [("processes", 1, 1 * N), ("processes", 2, 2 * N)]
    assert table.loc[("processes", 2, 2 * N), "runs"] == 5


def test_baseline_same_version_or_sequential(tmp_path):
    """The baseline must be the same version with 1 worker, or else sequential."""
    # processes is 10 s slower than sequential with 1 worker, and dask has no
    # runs with 1 worker.
    write_runs(tmp_path, "sequential", 1, 1 * N, [80] * 5)
    write_runs(tmp_path, "processes", 1, 1 * N, [90] * 5)
    write_runs(tmp_path, "processes", 2, 2 * N, [100] * 5)
    write_runs(tmp_path, "dask", 2, 2 * N, [120] * 5)
    table, _ = table_of(tmp_path)
    assert table.loc[("processes", 2, 2 * N), "efficiency"] == pytest.approx(90 / 100)
    assert table.loc[("processes", 2, 2 * N), "efficiency_vs_sequential"] == pytest.approx(80 / 100)
    assert table.loc[("dask", 2, 2 * N), "baseline"] == "sequential"
    assert table.loc[("dask", 2, 2 * N), "efficiency"] == pytest.approx(80 / 120)

    # The baseline="sequential" option always uses the sequential time.
    forced, _ = table_of(tmp_path, baseline="sequential")
    assert forced.loc[("processes", 2, 2 * N), "efficiency"] == pytest.approx(80 / 100)


def test_sequential_linearity_and_scaled_speedup(tmp_path):
    """Sequential runs on every size must give linearity and the scaled speedup."""
    # The sequential version needs 4.1 times the time for 4 times the reviews.
    write_runs(tmp_path, "sequential", 1, 1 * N, [80] * 5)
    write_runs(tmp_path, "sequential", 1, 4 * N, [328] * 5)
    write_runs(tmp_path, "processes", 1, 1 * N, [80] * 5)
    write_runs(tmp_path, "processes", 4, 4 * N, [100] * 5)
    table, skipped = table_of(tmp_path)
    assert skipped == 0
    assert table.loc[("sequential", 1, 1 * N), "linearity"] == 1.0
    assert table.loc[("sequential", 1, 4 * N), "linearity"] == pytest.approx(328 / (4 * 80))

    # Efficiency is only for the parallel versions.
    assert pd.isna(table.loc[("sequential", 1, 4 * N), "efficiency"])
    four = table.loc[("processes", 4, 4 * N)]
    assert four["efficiency"] == pytest.approx(0.8)

    # The scaled speedup compares 4 workers with 1 worker on the SAME 800
    # reviews.
    assert four["scaled_speedup"] == pytest.approx(328 / 100)


def test_no_baseline_no_efficiency(tmp_path):
    """Without any baseline there must be no efficiency, and a note must say so."""
    write_runs(tmp_path, "dask", 2, 2 * N, [120] * 5)
    table, skipped = table_of(tmp_path)
    assert pd.isna(table.loc[("dask", 2, 2 * N), "efficiency"])
    assert any("no baseline" in note for note in problems(table.reset_index(), skipped, 5))


def test_idle_share_and_score_per_review(tmp_path):
    """Idle share and score time per review must appear only where measured."""
    write_runs(tmp_path, "processes", 1, 1 * N, [80] * 5, compute_s=78, read_s=1, score_s=76, idle_s=1)
    write_runs(tmp_path, "processes", 2, 2 * N, [100] * 5, compute_s=98, read_s=2, score_s=160, idle_s=34)
    write_runs(tmp_path, "dask", 1, 1 * N, [90] * 5, compute_s=88, read_s=0.0, score_s=0.0, idle_s=88)
    table, _ = table_of(tmp_path)

    # The idle time is 17 % of the time of the 2 workers, and each review
    # costs more with 2 workers than with 1.
    two = table.loc[("processes", 2, 2 * N)]
    assert two["idle_share"] == pytest.approx(34 / (2 * 98))
    assert two["score_us_per_review"] == pytest.approx(1e6 * 160 / (2 * N))
    one = table.loc[("processes", 1, 1 * N)]
    assert two["score_us_per_review"] > one["score_us_per_review"]

    # Idle is explicitly measured even when stage subdivisions are unavailable.
    # Worker busy time is internal, so zero stage fields cannot hide idle_s.
    assert table.loc[("dask", 1, 1 * N), "idle_share"] == pytest.approx(1.0)
    assert pd.isna(table.loc[("dask", 1, 1 * N), "score_us_per_review"])


def test_problems_are_reported(tmp_path):
    """Everything that must be explained in the report must be listed as a note."""
    # dask has 3 runs where the project asks for 5 and takes its baseline from
    # another version; processes ran on another node.
    write_runs(tmp_path, "sequential", 1, 1 * N, [80] * 5)
    write_runs(tmp_path, "dask", 2, 2 * N, [120, 121, 119])
    write_runs(tmp_path, "processes", 1, 1 * N, [82] * 5, node="julia")
    table, skipped = table_of(tmp_path)
    notes = problems(table.reset_index(), skipped, 5)
    assert any("dask (workers = 2" in n and "3 of the 5 runs" in n for n in notes)
    assert any("dask has no runs with 1 worker" in n for n in notes)
    assert any("2 nodes" in n and "julia" in n for n in notes)

    # With only the complete sequential runs, there is nothing to report.
    assert problems(table.reset_index()[lambda t: t["version"] == "sequential"], 0, 5) == []


def test_configurations_are_kept_apart(tmp_path):
    """Two configurations of a version must be two lines, each with its own baseline."""
    for config, t1, t2 in [("batch=64MiB", 80, 100), ("batch=16MiB", 84, 90)]:
        write_runs(tmp_path, "processes", 1, 1 * N, [t1] * 5, config=config)
        write_runs(tmp_path, "processes", 2, 2 * N, [t2] * 5, config=config)
    runs = load_runs(sorted(glob.glob(os.path.join(str(tmp_path), "*", "runs.csv"))))
    table, _ = weak_table(runs, N)
    assert sorted(set(labels(table))) == ["processes (batch=16MiB)", "processes (batch=64MiB)"]
    by_config = table[table["workers"] == 2].set_index("config")["efficiency"]
    assert by_config["batch=64MiB"] == pytest.approx(80 / 100)
    assert by_config["batch=16MiB"] == pytest.approx(84 / 90)


def test_command_line_writes_table_and_plot(tmp_path, monkeypatch, capsys):
    """The program run from the command line must write the table and the plot."""
    pytest.importorskip("matplotlib")
    write_runs(tmp_path, "sequential", 1, 1 * N, [80] * 5)
    write_runs(tmp_path, "sequential", 1, 2 * N, [160] * 5)
    for version, t2 in [("processes", 90), ("dask", 100), ("polars", 158)]:
        write_runs(tmp_path, version, 1, 1 * N, [82] * 5)
        write_runs(tmp_path, version, 2, 2 * N, [t2] * 5)
    monkeypatch.setattr(sys, "argv", ["weak_scaling_comparison.py", "--dir", str(tmp_path), "--n-per-worker", str(N)])
    weak_scaling.main()

    # The table has four versions on two problem sizes.
    saved = pd.read_csv(tmp_path / "summaries" / "weak_scaling_table.csv")
    assert list(saved.columns) == weak_scaling.COLUMNS
    assert len(saved) == 8
    polars = saved[(saved["version"] == "polars") & (saved["workers"] == 2)].iloc[0]
    assert polars["efficiency"] == pytest.approx(82 / 158, abs=1e-4)

    # A real picture was drawn. Every version has 5 runs, so there is nothing
    # to explain and no note is printed.
    assert (tmp_path / "summaries" / "weak_scaling_plot.png").stat().st_size > 10_000
    assert "NOTE" not in capsys.readouterr().out
