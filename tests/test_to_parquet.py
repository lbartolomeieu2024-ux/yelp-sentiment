import glob
import json
import os

import pytest

pl = pytest.importorskip("polars")

from src.reader import read_reviews
from src.to_parquet import convert


def _make(path, n):
    with open(path, "w") as f:
        for i in range(n):
            rec = {"review_id": str(i), "user_id": "u", "business_id": f"b{i % 7}",
                   "date": f"2020-0{1 + i % 9}-15 10:00:00", "stars": float(1 + i % 5),
                   "useful": 0, "funny": 0, "cool": 0,
                   "text": "line one\nline two " * (1 + i % 5)}
            f.write(json.dumps(rec) + "\n")


def test_parquet_equals_reader(tmp_path):
    src = tmp_path / "all.json"
    _make(src, 300)
    out = tmp_path / "pq"
    n_rows, _, _, n_parts = convert(str(src), str(out), chunk_bytes=8000)
    assert n_parts > 1 and n_rows == 300
    parts = sorted(glob.glob(os.path.join(str(out), "part-*.parquet")))
    df = pl.concat([pl.read_parquet(p) for p in parts])
    assert df.columns == ["business_id", "month", "stars", "text"]
    got = list(df.iter_rows())
    assert got == list(read_reviews(str(src)))


def test_convert_preserves_existing_parts(tmp_path):
    source = tmp_path / "reviews.json"
    _make(source, 300)
    output = tmp_path / "parquet"
    convert(source, output, chunk_bytes=8000)
    original_parts = {part.name: part.read_bytes() for part in output.glob("part-*.parquet")}
    assert len(original_parts) > 1

    with pytest.raises(FileExistsError, match="new or empty Parquet output directory"):
        convert(source, output, chunk_bytes=16000)

    assert {part.name: part.read_bytes() for part in output.glob("part-*.parquet")} == original_parts


def test_convert_can_retry_after_invalid_input(tmp_path):
    source = tmp_path / "reviews.json"
    _make(source, 300)
    with source.open("a") as stream:
        stream.write("invalid JSON\n")
    output = tmp_path / "parquet"

    with pytest.raises(pl.exceptions.PolarsError):
        convert(source, output, chunk_bytes=8000)

    assert not output.exists()
    _make(source, 300)
    rows, _, _, _ = convert(source, output, chunk_bytes=8000)
    assert rows == 300
