"""Run existing pipelines on the same reviews and compare their output CSVs.

No scoring or aggregation is implemented here. The test prepares one seeded
dataset, calls the real command-line scripts, and checks their saved summaries.
Run with: python -m pytest tests/test_equivalence.py -v
"""

import csv
import math
from pathlib import Path
import subprocess
import sys

import pytest

from src.make_synthetic import generate
from src.to_parquet import convert


ROOT = Path(__file__).resolve().parents[1]
N_REVIEWS = 10000
REL_TOL = 1e-9
ABS_TOL = 1e-12  # also allow a tiny difference when the reference mean is zero

# This is the list of implementations to check against the sequential baseline.
# Each entry names an existing script, its input format, and extra CLI options.
# To add another implementation, add an entry here; do not copy its functions.
# JSON and Parquet inputs below contain the same reviews in the same order.
RUNNERS = [
    ("polars_map_1", "scripts/run_polars.py", "parquet", ["--workers", "1", "--scoring", "map_elements"]),
    ("polars_map_2", "scripts/run_polars.py", "parquet", ["--workers", "2", "--scoring", "map_elements"]),
    ("polars_batch_1", "scripts/run_polars.py", "parquet", ["--workers", "1", "--scoring", "batch"]),
    ("polars_batch_2", "scripts/run_polars.py", "parquet", ["--workers", "2", "--scoring", "batch"]),
]


def read_table(path):
    """Index a saved summary by business/month so row order does not matter."""
    with open(path, newline="", encoding="utf-8") as stream:
        reader = csv.DictReader(stream)
        columns = reader.fieldnames
        assert columns is not None, f"Missing CSV header: {path}"
        rows = {}
        for row in reader:
            key = (row["business_id"], row["month"])
            assert key not in rows, f"Duplicate business/month {key} in {path}"
            rows[key] = row
    return columns, rows


def assert_equivalent(reference_path, candidate_path):
    """Compare two existing summary CSVs; this also works for saved cluster runs."""
    columns, reference = read_table(reference_path)
    candidate_columns, candidate = read_table(candidate_path)
    assert candidate_columns == columns, "Output columns differ"
    assert candidate.keys() == reference.keys(), "Business/month groups differ"

    for key, expected in reference.items():
        actual = candidate[key]
        assert int(actual["n_reviews"]) == int(expected["n_reviews"]), (
            f"Review count differs for {key}"
        )

        # Equal integer class/agreement counts divided by the same total give
        # equal shares. Require exact shares, so count errors cannot hide behind
        # a floating-point tolerance. The output stores shares, not raw counters.
        for column in ("share_pos", "share_neu", "share_neg", "agreement"):
            a, b = float(actual[column]), float(expected[column])
            assert math.isfinite(a) and math.isfinite(b)
            assert a == b, f"{column} differs for {key}: {a} vs {b}"

        # Summing scores in a different order can change the final mean's last
        # digits. Reject missing/non-finite values and allow only a tiny error.
        a, b = float(actual["mean_compound"]), float(expected["mean_compound"])
        assert math.isfinite(a) and math.isfinite(b)
        assert math.isclose(a, b, rel_tol=REL_TOL, abs_tol=ABS_TOL), (
            f"Mean sentiment differs for {key}: {a} vs {b}"
        )


def run_script(script, input_path, output, n_reviews, options):
    """Call a real runner with this environment's Python; fail on any error."""
    # All generated data, output tables, and timing rows stay in pytest's
    # temporary directory. Correctness tests never append to project results/.
    command = [
        sys.executable, str(ROOT / script),
        "--input", str(input_path), "--n-reviews", str(n_reviews),
        "--output", str(output),
        "--results", str(output.with_suffix(".timings.csv")),
        *options,
    ]
    result = subprocess.run(
        command, cwd=ROOT, capture_output=True, text=True, timeout=180,
    )
    assert result.returncode == 0, (
        f"{script} failed:\n{result.stdout}\n{result.stderr}"
    )
    assert output.is_file(), f"{script} did not create {output}"


@pytest.fixture(scope="module")
def dataset(tmp_path_factory):
    """Prepare one reproducible dataset using the existing preparation modules."""
    folder = tmp_path_factory.mktemp("equivalence")
    json_path = folder / "reviews.json"
    parquet_path = folder / "parquet"
    generate(str(json_path), N_REVIEWS, seed=42, n_businesses=5)
    # Several partitions exercise reading multiple files. Small business counts
    # ensure that groups contain repeated reviews, rather than only single rows.
    n_rows, _, _, n_parts = convert(str(json_path), str(parquet_path), 256 * 1024)
    assert n_rows == N_REVIEWS and n_parts > 1
    return folder, {"json": json_path, "parquet": parquet_path}


@pytest.fixture(scope="module", params=[137, N_REVIEWS], ids=["first_137", "all_10000"])
def baseline(dataset, request):
    """Run the sequential script once per size and share its saved reference."""
    folder, inputs = dataset
    n = request.param
    output = folder / f"sequential_{n}.csv"
    run_script("scripts/run_sequential.py", inputs["json"], output, n, ["--workers", "1"])
    _, rows = read_table(output)
    assert sum(int(row["n_reviews"]) for row in rows.values()) == n
    return output, n


@pytest.mark.parametrize("name,script,input_kind,options", RUNNERS, ids=[r[0] for r in RUNNERS])
def test_runner_matches_sequential(dataset, baseline, name, script, input_kind, options):
    """Every configured implementation must match the baseline on the same rows."""
    folder, inputs = dataset
    reference, n = baseline
    output = folder / f"{name}_{n}.csv"
    run_script(script, inputs[input_kind], output, n, options)
    assert_equivalent(reference, output)


@pytest.mark.parametrize("change", ["count", "mean", "duplicate", "reorder"])
def test_comparison_detects_errors(baseline, tmp_path, change):
    """Check that the comparison catches bad outputs and accepts a new row order."""
    reference, _ = baseline
    columns, indexed = read_table(reference)
    rows = list(indexed.values())
    if change == "count":
        rows[0]["n_reviews"] = str(int(rows[0]["n_reviews"]) + 1)
    elif change == "mean":
        rows[0]["mean_compound"] = str(float(rows[0]["mean_compound"]) + 0.1)
    elif change == "duplicate":
        rows.append(rows[0])
    else:
        rows.reverse()
    candidate = tmp_path / "changed.csv"
    with candidate.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)
    if change == "reorder":
        assert_equivalent(reference, candidate)
    else:
        with pytest.raises(AssertionError):
            assert_equivalent(reference, candidate)
