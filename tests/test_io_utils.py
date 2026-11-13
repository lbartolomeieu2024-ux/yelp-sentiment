import csv
import json
from multiprocessing import Pool

import pytest

from src.io_utils import (
    RESULT_COLUMNS, append_result_row, read_range, read_reviews_range,
    split_byte_ranges,
)
from src.reader import read_reviews


def _make(path, n, trailing_newline=True):
    lines = []
    for i in range(n):
        rec = {"business_id": f"b{i % 7}", "date": f"2020-0{1 + i % 9}-15 10:00:00",
               "stars": float(1 + i % 5), "text": "word " * (1 + i * 13 % 50)}
        lines.append(json.dumps(rec))
    path.write_text("\n".join(lines) + ("\n" if trailing_newline else ""))


@pytest.mark.parametrize("k", [1, 2, 3, 7, 50, 500])
@pytest.mark.parametrize("nl", [True, False])
def test_ranges_cover_file_exactly(tmp_path, k, nl):
    p = tmp_path / "f.json"
    _make(p, 100, nl)
    ranges = split_byte_ranges(str(p), k)
    got = [l for a, b in ranges for l in read_range(str(p), a, b)]
    assert got == p.read_bytes().splitlines(keepends=True)


def test_ranges_equal_reader(tmp_path):
    p = tmp_path / "f.json"
    _make(p, 100)
    ranges = split_byte_ranges(str(p), 6)
    got = [r for a, b in ranges for r in read_reviews_range(str(p), a, b)]
    assert got == list(read_reviews(str(p)))


def _write_rows(args):
    path, i = args
    for j in range(25):
        append_result_row(path, {"version": f"v{i}", "workers": j})


def test_append_header_once_and_concurrent(tmp_path):
    p = str(tmp_path / "res.csv")
    with Pool(4) as pool:
        pool.map(_write_rows, [(p, i) for i in range(4)])
    rows = list(csv.DictReader(open(p)))
    assert len(rows) == 100
    assert list(rows[0].keys()) == RESULT_COLUMNS
    assert open(p).read().count("version,workers") == 1
