"""Check process_batch, merge, merge_into, and to_table of src/aggregate.py.

The tests use the four reviews of the team's worked example and small seeded
groups of reviews. They confirm that splitting the reviews into batches and
merging the partial tables, in any order, gives the same table as processing
everything at once.
Run with: python -m pytest tests/test_aggregate.py -v
"""

import random
from functools import reduce

import pytest

from src.aggregate import process_batch, merge, merge_into, to_table

# These are the four reviews of the worked example. Their compound scores and
# classes are 0.8074 (positive, agrees with the stars), 0.0 (neutral, does not
# agree), -0.3412 (negative, agrees), and -0.5849 (negative, agrees).
EXAMPLE = [("B1", "2018-07", 5, "The pizza was great and the staff were friendly."),
           ("B1", "2018-08", 4, "We ordered at 8pm."),
           ("B1", "2018-07", 2, "It was not good at all."),
           ("B2", "2018-07", 1, "Very bad service, never again.")]

# These are the integer counters, which must match exactly.
COUNTS = ["n", "n_pos", "n_neu", "n_neg", "n_agree"]


def make_reviews(n, seed=0):
    """Build n reviews from a few texts, businesses, and months, with a seed."""
    texts = ["The pizza was great and the staff were friendly.", "We ordered at 8pm.",
             "It was not good at all.", "Very bad service, never again.",
             "Absolutely wonderful food.", "The food was okay."]
    rng = random.Random(seed)
    return [(rng.choice(["B1", "B2", "B3", "B4"]), rng.choice(["2018-07", "2018-08", "2018-09"]),
             rng.randint(1, 5), rng.choice(texts)) for _ in range(n)]


def assert_same(a, b):
    """Require the same keys, equal counts, and sums within a tiny tolerance."""
    # The counts must be exactly equal. The sums are compared with a relative
    # tolerance of 1e-9, because the order of float additions can change the
    # last digits.
    assert a.keys() == b.keys()
    for key in a:
        for name in COUNTS:
            assert a[key][name] == b[key][name]
        assert a[key]["sum"] == pytest.approx(b[key]["sum"], rel=1e-9, abs=1e-12)


def test_process_batch_example():
    """process_batch must give the table computed by hand for the four reviews."""
    agg = process_batch(EXAMPLE)
    assert agg[("B1", "2018-07")] == {"n": 2, "n_pos": 1, "n_neu": 0, "n_neg": 1,
                                      "sum": pytest.approx(0.4662), "n_agree": 2}
    assert agg[("B1", "2018-08")]["n_neu"] == 1 and agg[("B1", "2018-08")]["n_agree"] == 0
    assert agg[("B2", "2018-07")]["n_neg"] == 1


def test_merge_equals_sequential():
    """Splitting into batches and merging must match processing all at once."""
    reviews = make_reviews(300)

    # Compute the sequential result, then nine batches, like nine workers.
    full = process_batch(reviews)
    parts = [process_batch(reviews[i:i + 37]) for i in range(0, 300, 37)]
    assert_same(reduce(merge, parts, {}), full)


@pytest.mark.parametrize("seed", range(5))
def test_merge_any_order(seed):
    """The order of merging must not change the result: workers finish in any order."""
    reviews = make_reviews(300)
    full = process_batch(reviews)
    parts = [process_batch(reviews[i:i + 37]) for i in range(0, 300, 37)]

    # Every seed gives a different finishing order.
    random.Random(seed).shuffle(parts)
    assert_same(reduce(merge, parts, {}), full)


def test_merge_empty():
    """Merging with an empty table (a worker without reviews) must change nothing."""
    agg = process_batch(EXAMPLE)
    assert merge(agg, {}) == agg
    assert merge({}, agg) == agg
    assert merge({}, {}) == {}


def test_merge_does_not_modify_inputs():
    """merge must not change its inputs, so reusing them never counts reviews twice."""
    a, b = process_batch(EXAMPLE[:2]), process_batch(EXAMPLE[2:])
    a_before, b_before = repr(a), repr(b)
    merge(a, b)
    assert repr(a) == a_before and repr(b) == b_before


def test_to_table():
    """to_table must divide correctly and sort the rows by business and month."""
    rows = to_table(process_batch(EXAMPLE))
    assert [(r["business_id"], r["month"]) for r in rows] == [("B1", "2018-07"), ("B1", "2018-08"), ("B2", "2018-07")]
    first = rows[0]
    assert first["n_reviews"] == 2
    assert first["share_pos"] == 0.5 and first["share_neg"] == 0.5
    assert first["mean_compound"] == pytest.approx(0.2331)
    assert first["agreement"] == 1.0

    # The three shares of each row add up to 1.
    for r in rows:
        assert r["share_pos"] + r["share_neu"] + r["share_neg"] == pytest.approx(1.0)


def test_merge_into_equals_merge():
    """With partials in the same order, merge_into must equal merge exactly."""
    reviews = make_reviews(300)

    # Make nine batches, like nine workers. The old way builds a new table on
    # every call; the new way always adds into the same table.
    parts = [process_batch(reviews[i:i + 37]) for i in range(0, 300, 37)]
    expected = reduce(merge, parts, {})
    total = {}
    for part in parts:
        merge_into(total, part)

    # The tables are exactly equal, also the sums: both functions add the same
    # numbers in the same order.
    assert total == expected


@pytest.mark.parametrize("seed", range(5))
def test_merge_into_any_order(seed):
    """With merge_into, the order of the partials must not change the result either."""
    reviews = make_reviews(300)
    full = process_batch(reviews)
    parts = [process_batch(reviews[i:i + 37]) for i in range(0, 300, 37)]

    # Every seed gives a different finishing order.
    random.Random(seed).shuffle(parts)
    total = {}
    for part in parts:
        merge_into(total, part)
    assert_same(total, full)


def test_merge_into_empty():
    """An empty partial must change nothing, and an empty total takes the partial."""
    agg = process_batch(EXAMPLE)
    expected = process_batch(EXAMPLE)

    # A worker that got no reviews has nothing to add. An empty total becomes
    # equal to the partial that is merged into it.
    assert merge_into(agg, {}) == expected
    assert merge_into({}, agg) == expected
    assert merge_into({}, {}) == {}


def test_merge_into_is_in_place():
    """merge_into must change a itself and return it, without building new rows."""
    a, b = process_batch(EXAMPLE[:2]), process_batch(EXAMPLE[2:])

    # Remember which row object each key of a had before the merge.
    rows_before = {key: id(row) for key, row in a.items()}
    result = merge_into(a, b)

    # The same table comes back, not a new one. The rows that a already had
    # are the same objects with the new numbers, and a now holds the four
    # reviews.
    assert result is a
    assert all(id(a[key]) == row_id for key, row_id in rows_before.items())
    assert a == process_batch(EXAMPLE)


def test_merge_into_does_not_modify_b():
    """merge_into must never change b, also not later: a takes copies of its rows."""
    a, b, c = {}, process_batch(EXAMPLE[:2]), process_batch(EXAMPLE[2:])
    b_before = repr(b)

    # Every key of b is new for a. Merging c then adds a second review to
    # ("B1", "2018-07"), a key that came from b.
    merge_into(a, b)
    merge_into(a, c)

    # b still has its own numbers: a and b do not share any row.
    assert repr(b) == b_before
    assert a == process_batch(EXAMPLE)


def test_merge_into_tree():
    """Merging in a tree, pairs and then pairs of pairs, must match one by one."""
    reviews = make_reviews(300)
    full = process_batch(reviews)

    # Start from nine partials and merge them in pairs until one table is
    # left: 9 -> 5 -> 3 -> 2 -> 1 tables. With an odd number, the last one
    # waits for the next level.
    level = [process_batch(reviews[i:i + 37]) for i in range(0, 300, 37)]
    while len(level) > 1:
        pairs = [merge_into(level[i], level[i + 1]) for i in range(0, len(level) - 1, 2)]
        level = pairs + level[len(level) - len(level) % 2:]
    assert_same(level[0], full)
