import json

from src.reader import read_reviews


def test_read_reviews(tmp_path):
    rows = [
        {"business_id": "b1", "date": "2019-03-14 10:22:00", "stars": 4, "text": "Good"},
        {"business_id": "b2", "date": "2020-11-01 08:00:00", "stars": 1, "text": "Bad"},
    ]
    path = tmp_path / "reviews.json"
    path.write_text("\n".join(json.dumps(r) for r in rows), encoding="utf-8")

    assert list(read_reviews(str(path))) == [
        ("b1", "2019-03", 4, "Good"),
        ("b2", "2020-11", 1, "Bad"),
    ]
