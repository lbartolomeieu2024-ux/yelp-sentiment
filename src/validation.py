"""Compare saved summary tables with a sequential one-worker reference.

Both tables must represent the same reviews. This module reads CSVs only;
it never runs the sentiment pipelines or compares their timing measurements.
"""
import csv
import math
from pathlib import Path


COLUMNS = [
    "business_id", "month", "n_reviews", "share_pos", "share_neu",
    "share_neg", "mean_compound", "agreement",
]
REL_TOL = 1e-9
ABS_TOL = 1e-12


def _rows(path):
    """Read and check one summary row at a time, without loading review text."""
    with Path(path).expanduser().open(newline="", encoding="utf-8") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != COLUMNS:
            raise ValueError(f"{path}: expected business/month summary columns")
        for line, row in enumerate(reader, start=2):
            if None in row or any(value is None or value == "" for value in row.values()):
                raise ValueError(f"{path}: incomplete or extra fields at line {line}")
            key = (row["business_id"], row["month"])
            try:
                count = int(row["n_reviews"])
                values = tuple(float(row[name]) for name in COLUMNS[3:])
            except ValueError as exc:
                raise ValueError(f"{path}: invalid number for {key}") from exc
            if count < 1 or not all(math.isfinite(value) for value in values):
                raise ValueError(f"{path}: invalid count or non-finite value for {key}")
            yield key, (count, *values)


def validate_table(reference_path, output_path):
    """Print PASS or raise ValueError if the saved output differs.

    Keys, counts and shares must match exactly. Only mean_compound permits
    rounding differences (relative 1e-9, absolute 1e-12). Row order may differ.
    Keep this call outside the pipeline's measured stages.
    """
    reference_path = Path(reference_path).expanduser().resolve()
    output_path = Path(output_path).expanduser().resolve()
    if reference_path == output_path:
        raise ValueError("The output must not overwrite its sequential reference")
    reference = {}
    for key, values in _rows(reference_path):
        if key in reference:
            raise ValueError(f"{reference_path}: duplicate business/month {key}")
        reference[key] = values
    if not reference:
        raise ValueError(f"{reference_path}: reference has no summary rows")

    # Removing matched keys detects missing and duplicate groups while streaming
    # the candidate. The reference dictionary also detects unexpected groups.
    remaining = set(reference)
    for key, actual in _rows(output_path):
        if key not in reference:
            raise ValueError(f"{output_path}: unexpected business/month {key}")
        if key not in remaining:
            raise ValueError(f"{output_path}: duplicate business/month {key}")
        expected = reference[key]
        for name, a, b in zip(COLUMNS[2:], actual, expected):
            equal = (math.isclose(a, b, rel_tol=REL_TOL, abs_tol=ABS_TOL)
                     if name == "mean_compound" else a == b)
            if not equal:
                raise ValueError(f"{output_path}: {name} differs for {key}: "
                                 f"output={a}, reference={b}")
        remaining.remove(key)
    if remaining:
        raise ValueError(f"{output_path}: missing {len(remaining)} business/month groups")
    print(f"VALIDATION PASS: {output_path} matches {reference_path} "
          f"({len(reference)} business/month groups)")
    return len(reference)
