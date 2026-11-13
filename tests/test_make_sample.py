import json

import pytest

from src.make_sample import make_sample


def _write(path, n):
    with open(path, "w") as f:
        for i in range(n):
            f.write(json.dumps({"review_id": str(i)}) + "\n")


def test_size_order_and_reproducible(tmp_path):
    src = tmp_path / "all.json"
    _write(src, 1000)
    a, b, c = (tmp_path / f"{k}.json" for k in "abc")
    make_sample(str(src), str(a), 100, seed=1)
    make_sample(str(src), str(b), 100, seed=1)
    make_sample(str(src), str(c), 100, seed=2)
    ids = [int(json.loads(x)["review_id"]) for x in a.read_text().splitlines()]
    assert len(ids) == 100 and ids == sorted(ids) and len(set(ids)) == 100
    assert a.read_text() == b.read_text()
    assert a.read_text() != c.read_text()


def test_n_too_large(tmp_path):
    src = tmp_path / "all.json"
    _write(src, 10)
    with pytest.raises(ValueError):
        make_sample(str(src), str(tmp_path / "o.json"), 11, seed=1)
