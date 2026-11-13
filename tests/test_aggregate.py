# Tests for src/aggregate.py: process_batch, merge and to_table
# to run with: python -m pytest tests/test_aggregate.py -v
import random
from functools import reduce

import pytest

from src.aggregate import process_batch, merge, to_table

# the 4 reviews of our worked example: line, key, compound, class, and if it agrees with stars
EXAMPLE = [("B1", "2018-07", 5, "The pizza was great and the staff were friendly."),  # 0.8074 positive, agrees
           ("B1", "2018-08", 4, "We ordered at 8pm."),                                 # 0.0 neutral, does not agree
           ("B1", "2018-07", 2, "It was not good at all."),                            # -0.3412 negative, agrees
           ("B2", "2018-07", 1, "Very bad service, never again.")]                     # -0.5849 negative, agrees

COUNTS = ["n", "n_pos", "n_neu", "n_neg", "n_agree"]  # integer counters, must match exactly


def make_reviews(n, seed=0):
    # builds n reviews from a few texts, businesses and months, reproducible because of the seed
    texts = ["The pizza was great and the staff were friendly.", "We ordered at 8pm.",
             "It was not good at all.", "Very bad service, never again.",
             "Absolutely wonderful food.", "The food was okay."]
    rng = random.Random(seed)
    return [(rng.choice(["B1", "B2", "B3", "B4"]), rng.choice(["2018-07", "2018-08", "2018-09"]),
             rng.randint(1, 5), rng.choice(texts)) for _ in range(n)]


def assert_same(a, b):
    # same keys; counts exactly equal; sums equal within a relative tolerance of 1e-9,
    # because the order of float additions can change the last digits
    assert a.keys() == b.keys()
    for key in a:
        for name in COUNTS:
            assert a[key][name] == b[key][name]
        assert a[key]["sum"] == pytest.approx(b[key]["sum"], rel=1e-9, abs=1e-12)


#1 process_batch gives the table we computed by hand for the 4 example reviews
def test_process_batch_example():
    agg = process_batch(EXAMPLE)
    assert agg[("B1", "2018-07")] == {"n": 2, "n_pos": 1, "n_neu": 0, "n_neg": 1,
                                      "sum": pytest.approx(0.4662), "n_agree": 2}
    assert agg[("B1", "2018-08")]["n_neu"] == 1 and agg[("B1", "2018-08")]["n_agree"] == 0
    assert agg[("B2", "2018-07")]["n_neg"] == 1


#2 splitting into batches and merging gives the same result as processing everything at once
def test_merge_equals_sequential():
    reviews = make_reviews(300)
    full = process_batch(reviews)                                   # sequential version
    parts = [process_batch(reviews[i:i + 37]) for i in range(0, 300, 37)]  # 9 batches, like 9 workers
    assert_same(reduce(merge, parts, {}), full)


#3 the order in which the partials are merged does not change the result (workers finish in any order)
@pytest.mark.parametrize("seed", range(5))
def test_merge_any_order(seed):
    reviews = make_reviews(300)
    full = process_batch(reviews)
    parts = [process_batch(reviews[i:i + 37]) for i in range(0, 300, 37)]
    random.Random(seed).shuffle(parts)                             # a different finishing order each time
    assert_same(reduce(merge, parts, {}), full)


#4 merging with an empty table changes nothing (a worker that got no reviews)
def test_merge_empty():
    agg = process_batch(EXAMPLE)
    assert merge(agg, {}) == agg
    assert merge({}, agg) == agg
    assert merge({}, {}) == {}


#5 merge does not change its inputs, so they can be reused without counting reviews twice
def test_merge_does_not_modify_inputs():
    a, b = process_batch(EXAMPLE[:2]), process_batch(EXAMPLE[2:])
    a_before, b_before = repr(a), repr(b)
    merge(a, b)
    assert repr(a) == a_before and repr(b) == b_before


#6 to_table divides correctly and returns the rows sorted by business and month
def test_to_table():
    rows = to_table(process_batch(EXAMPLE))
    assert [(r["business_id"], r["month"]) for r in rows] == [("B1", "2018-07"), ("B1", "2018-08"), ("B2", "2018-07")]
    first = rows[0]
    assert first["n_reviews"] == 2
    assert first["share_pos"] == 0.5 and first["share_neg"] == 0.5
    assert first["mean_compound"] == pytest.approx(0.2331)
    assert first["agreement"] == 1.0
    for r in rows:                                                  # the 3 shares of each row add up to 1
        assert r["share_pos"] + r["share_neu"] + r["share_neg"] == pytest.approx(1.0)