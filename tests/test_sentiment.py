import pytest

from src.sentiment import label, score

CASES = [
    ("I love this place, the staff was amazing.", "positive"),
    ("Absolutely wonderful food and great service.", "positive"),
    ("This is terrible, the worst meal ever.", "negative"),
    ("Very bad service, I will never come back.", "negative"),
    ("It was not good at all.", "negative"),
    ("The food was not bad.", "positive"),
    ("The table was by the window.", "neutral"),
]


@pytest.mark.parametrize("text,expected", CASES)
def test_label_matches_expected(text, expected):
    assert label(score(text)) == expected


def test_label_thresholds():
    assert label(-0.05) == "negative"
    assert label(0.05) == "positive"
    assert label(0.0) == "neutral"
