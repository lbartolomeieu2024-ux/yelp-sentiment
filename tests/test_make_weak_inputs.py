"""Check the weak-scaling inputs made by src/make_weak_inputs.py.

The tests build a small synthetic "full file" and make the samples and the
Parquet folders of the weak-scaling experiment from it. They confirm that the
problem grows with the workers, that the sample is random and reproducible, and
that the JSON and Parquet versions hold the same reviews.
Run with: python -m pytest tests/test_make_weak_inputs.py -v
"""

import csv
import glob
import os
import sys

import pytest

# The Parquet conversion needs Polars, like tests/test_to_parquet.py. These
# tests are skipped when it is not installed.
pl = pytest.importorskip("polars")

from src import make_weak_inputs
from src.io_utils import RESULT_COLUMNS
from src.make_synthetic import generate
from src.make_weak_inputs import MANIFEST_COLUMNS, input_paths, make_input, write_manifest
from src.reader import read_reviews

# These tests use 200 reviews per worker (200,000 in the real experiment).
N_PER_WORKER = 200


@pytest.fixture
def full(tmp_path):
    """Create the "full file" of the tests: 3,000 synthetic reviews."""
    # The generator of src/make_synthetic.py makes the same reviews every time.
    path = tmp_path / "full.json"
    generate(str(path), 3000, seed=7, n_businesses=50)
    return str(path)


def make(full, tmp_path, workers, seed=42, parts_per_worker=3, folder="data"):
    """Make the inputs of one worker count inside pytest's temporary folder."""
    return make_input(full, str(tmp_path / folder), workers, N_PER_WORKER, seed, parts_per_worker,
                      str(tmp_path / "conversion.csv"))


@pytest.mark.parametrize("workers", [1, 2, 4, 8])
def test_size_and_parts_grow_with_workers(full, tmp_path, workers):
    """The problem must grow with the workers, in the JSON and in the Parquet."""
    # Every worker count gets workers x 200 reviews and three parts per worker.
    row = make(full, tmp_path, workers)
    n = workers * N_PER_WORKER
    json_path, parquet_dir = input_paths(str(tmp_path / "data"), n)
    assert row["n_reviews"] == n and row["workers"] == workers
    assert len(list(read_reviews(json_path))) == n

    # There must be enough Parquet parts for every worker, with n rows in all.
    parts = glob.glob(os.path.join(parquet_dir, "part-*.parquet"))
    assert len(parts) == 3 * workers == row["parquet_parts"]
    assert sum(pl.read_parquet(p).height for p in parts) == n == row["parquet_rows"]


def test_sample_is_random_and_in_file_order(full, tmp_path):
    """The sample must be random, not the first N lines, and keep the file order."""
    make(full, tmp_path, 2)
    json_path, _ = input_paths(str(tmp_path / "data"), 2 * N_PER_WORKER)
    all_lines = open(full).read().splitlines()
    sample = open(json_path).read().splitlines()

    # Every sampled review is a review of the full file, in the same order as
    # in the full file.
    position = {line: i for i, line in enumerate(all_lines)}
    where = [position[line] for line in sample]
    assert where == sorted(where)

    # The sample is not just the first 400 lines: it reaches far beyond them.
    assert sample != all_lines[:len(sample)]
    assert max(where) > 2 * len(sample)


def test_same_seed_same_sample(full, tmp_path):
    """The same seed must give exactly the same sample, and another seed another one."""
    a = make(full, tmp_path, 2, seed=42, folder="a")
    b = make(full, tmp_path, 2, seed=42, folder="b")
    c = make(full, tmp_path, 2, seed=43, folder="c")
    assert a["sha256"] == b["sha256"]
    assert a["sha256"] != c["sha256"]


def test_parquet_equals_json(full, tmp_path):
    """The Parquet must hold the same reviews as the JSON sample, in the same order."""
    # This guarantees that all the versions read the same data.
    make(full, tmp_path, 2)
    json_path, parquet_dir = input_paths(str(tmp_path / "data"), 2 * N_PER_WORKER)
    parts = sorted(glob.glob(os.path.join(parquet_dir, "part-*.parquet")))
    from_parquet = [row for p in parts for row in pl.read_parquet(p).iter_rows()]
    assert from_parquet == list(read_reviews(json_path))


def test_remake_replaces_old_parts(full, tmp_path):
    """Making a size again must leave no part of the earlier run behind."""
    # The first run makes 10 parts, and the second run makes 4 parts.
    make(full, tmp_path, 2, parts_per_worker=5)
    row = make(full, tmp_path, 2, parts_per_worker=2)
    _, parquet_dir = input_paths(str(tmp_path / "data"), 2 * N_PER_WORKER)
    assert len(glob.glob(os.path.join(parquet_dir, "part-*.parquet"))) == 4 == row["parquet_parts"]

    # The old parts would have doubled the reviews.
    assert row["parquet_rows"] == 2 * N_PER_WORKER


def test_sample_larger_than_file_fails(full, tmp_path):
    """A problem bigger than the full file must be an error, not a smaller sample."""
    # 16 x 200 = 3,200 reviews, but the file has only 3,000.
    with pytest.raises(ValueError):
        make(full, tmp_path, 16)


def test_manifest_one_row_per_size(full, tmp_path):
    """The manifest must have one sorted row per size, replaced when made again."""
    path = str(tmp_path / "inputs.csv")
    write_manifest(path, [make(full, tmp_path, 4), make(full, tmp_path, 1)])

    # The second call makes the size of 4 workers again, with another seed.
    write_manifest(path, [make(full, tmp_path, 4, seed=1), make(full, tmp_path, 2)])
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    assert list(rows[0].keys()) == MANIFEST_COLUMNS
    assert [int(r["workers"]) for r in rows] == [1, 2, 4]
    assert [int(r["n_reviews"]) for r in rows] == [200, 400, 800]

    # The row of 4 workers is the new one, with seed 1.
    assert [r["seed"] for r in rows] == ["42", "42", "1"]


def test_conversion_is_logged(full, tmp_path):
    """Every conversion must be logged with the columns of the results CSV."""
    # The same row is logged by src/to_parquet.py for the full file.
    make(full, tmp_path, 1)
    make(full, tmp_path, 2)
    with open(tmp_path / "conversion.csv", newline="") as f:
        rows = list(csv.DictReader(f))
    assert list(rows[0].keys()) == RESULT_COLUMNS
    assert [r["version"] for r in rows] == ["to_parquet", "to_parquet"]
    assert [int(r["n_reviews"]) for r in rows] == [200, 400]

    # Two workers with three parts each give six parts.
    assert rows[1]["config"].endswith("parts=6")


def test_command_line(full, tmp_path, monkeypatch, capsys):
    """The program run from the command line must make every size and the manifest."""
    # The job runs the program in the same way, with these arguments.
    out = tmp_path / "out"
    monkeypatch.setattr(sys, "argv", ["make_weak_inputs", "--full", full, "--data-dir", str(tmp_path / "data"),
                                      "--out", str(out), "--workers", "1", "2", "4",
                                      "--n-per-worker", str(N_PER_WORKER), "--parts-per-worker", "2"])
    make_weak_inputs.main()
    with open(out / "inputs.csv", newline="") as f:
        rows = list(csv.DictReader(f))
    assert [int(r["n_reviews"]) for r in rows] == [200, 400, 800]
    assert [int(r["parquet_parts"]) for r in rows] == [2, 4, 8]
    assert "bytes per review between" in capsys.readouterr().out
