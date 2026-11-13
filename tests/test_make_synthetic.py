import json

from src.make_synthetic import generate
from src.reader import read_reviews

FIELDS = {"review_id", "user_id", "business_id", "stars", "useful",
          "funny", "cool", "text", "date"}


def test_schema_count_and_reader(tmp_path):
    p = tmp_path / "s.json"
    generate(str(p), 200, seed=1, n_businesses=10)
    lines = p.read_text().splitlines()
    assert len(lines) == 200
    assert set(json.loads(lines[0])) == FIELDS
    rows = list(read_reviews(str(p)))
    assert len(rows) == 200
    assert all(1 <= r[2] <= 5 and len(r[1]) == 7 for r in rows)


def test_reproducible(tmp_path):
    a, b, c = (tmp_path / f"{k}.json" for k in "abc")
    generate(str(a), 100, seed=1, n_businesses=10)
    generate(str(b), 100, seed=1, n_businesses=10)
    generate(str(c), 100, seed=2, n_businesses=10)
    assert a.read_text() == b.read_text()
    assert a.read_text() != c.read_text()


def test_sentiment_follows_stars(tmp_path):
    from src.sentiment import score
    p = tmp_path / "s.json"
    generate(str(p), 2000, seed=3, n_businesses=10)
    by_star = {s: [] for s in range(1, 6)}
    for _, _, stars, text in read_reviews(str(p)):
        by_star[stars].append(score(text))
    mean = {s: sum(v) / len(v) for s, v in by_star.items()}
    print(mean)
    assert mean[1] < mean[3] < mean[5]
    assert mean[1] < -0.2 and mean[5] > 0.2
